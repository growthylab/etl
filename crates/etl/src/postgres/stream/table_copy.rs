use std::{
    mem::size_of,
    pin::Pin,
    task::{Context, Poll},
};

use futures::Stream;
use metrics::counter;
use pin_project_lite::pin_project;
use tokio_postgres::CopyOutStream;
use tracing::error;

use crate::{
    data::{SizeHint, TableRow, owned_heap_size_hint},
    error::{ErrorKind, EtlResult},
    observability::ETL_ROW_CONVERSION_SKIPPED_TOTAL,
    postgres::codec::parse_table_row_from_postgres_copy_bytes,
    schema::{ColumnSchema, TableId, TableName},
    source_payload_metadata::TableCopyPayloadMetadata,
};

/// A decoded table-copy row paired with its PostgreSQL source metadata.
#[derive(Debug)]
pub(crate) struct TableCopyRow {
    /// Decoded row sent to the destination.
    row: TableRow,
    /// Metadata for the text-format row received from PostgreSQL.
    metadata: TableCopyPayloadMetadata,
}

impl TableCopyRow {
    /// Consumes the row and returns its decoded value and source metadata.
    pub(crate) fn into_parts(self) -> (TableRow, TableCopyPayloadMetadata) {
        (self.row, self.metadata)
    }
}

impl SizeHint for TableCopyRow {
    /// Returns the decoded row estimate used to control batching.
    ///
    /// The PostgreSQL COPY source metadata is retained separately for metrics
    /// and usage accounting.
    fn size_hint(&self) -> usize {
        size_of::<Self>().saturating_add(owned_heap_size_hint(&self.row))
    }
}

pin_project! {
    /// A stream that yields rows from a Postgres COPY operation.
    ///
    /// This stream wraps a [`CopyOutStream`] and converts each row into a [`TableRow`]
    /// using the provided column schemas. The conversion process handles both text and
    /// binary format data.
    #[must_use = "streams do nothing unless polled"]
    pub(crate) struct TableCopyStream {
        #[pin]
        stream: CopyOutStream,
        column_schemas: Vec<ColumnSchema>,
        table_id: TableId,
        table_name: TableName,
    }
}

impl TableCopyStream {
    /// Creates a new [`TableCopyStream`] from a [`CopyOutStream`] and column
    /// schemas.
    ///
    /// The column schemas are used to convert the raw Postgres data into
    /// [`TableRow`]s.
    pub(crate) fn wrap(
        stream: CopyOutStream,
        column_schemas: Vec<ColumnSchema>,
        table_id: TableId,
        table_name: TableName,
    ) -> Self {
        Self { stream, column_schemas, table_id, table_name }
    }
}

impl Stream for TableCopyStream {
    type Item = EtlResult<TableCopyRow>;

    /// Polls the stream for the next converted table row with comprehensive
    /// error handling.
    ///
    /// This method handles the complex process of converting raw Postgres COPY
    /// data into structured [`TableRow`] objects, with detailed error
    /// reporting for various failure modes.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        loop {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                // Row copy received.
                Poll::Ready(Some(Ok(row))) => {
                    let metadata = TableCopyPayloadMetadata::new(row.len() as u64);

                    // Conversion step: transform raw bytes into structured TableRow.
                    // This is where most errors occur due to data format or type issues.
                    match parse_table_row_from_postgres_copy_bytes(
                        &row,
                        this.column_schemas.as_slice(),
                    ) {
                        Ok(row) => return Poll::Ready(Some(Ok(TableCopyRow { row, metadata }))),
                        Err(err) if err.kind() == ErrorKind::RowValueConversionError => {
                            // A row the destination cannot represent must not fail
                            // the whole table copy and pipeline. Skip it, keep the
                            // table and error chain on the log, and expose the gap
                            // through the counter.
                            error!(
                                event_type = "replicator_row_conversion_skipped",
                                table_id = this.table_id.0,
                                table_name = %this.table_name,
                                error = %err,
                                "skipping a table copy row that could not be converted"
                            );
                            counter!(
                                ETL_ROW_CONVERSION_SKIPPED_TOTAL,
                                "worker_type" => "table_sync",
                            )
                            .increment(1);

                            continue;
                        }
                        Err(err) => return Poll::Ready(Some(Err(err))),
                    }
                }
                // Postgres connection or protocol-level failure.
                Poll::Ready(Some(Err(err))) => return Poll::Ready(Some(Err(err.into()))),
                // Normal completion, no more rows available.
                Poll::Ready(None) => return Poll::Ready(None),
            }
        }
    }
}
