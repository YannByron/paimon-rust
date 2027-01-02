// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::io::{FileIOBuilder, FileIOProvider};
use crate::spec::{
    DataEvolutionIndexSourceMeta, DataType, IntType, PrimaryKeyIndexSourceFile,
    PrimaryKeyIndexSourceMeta, Schema, TableSchema,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

#[derive(Debug)]
struct StatFailure {
    operator: opendal::Operator,
    calls: AtomicUsize,
    fail_stat: bool,
}
#[async_trait::async_trait]
impl FileIOProvider for StatFailure {
    async fn create(&self, path: &str) -> Result<(opendal::Operator, String)> {
        if path.ends_with("/new.index")
            && self.calls.fetch_add(1, Ordering::SeqCst) == 1
            && self.fail_stat
        {
            return Err(Error::UnexpectedError {
                message: "injected index stat failure".into(),
                source: None,
            });
        }
        Ok((
            self.operator.clone(),
            path.strip_prefix("index-test:/").unwrap().into(),
        ))
    }
}

fn output_table(fail_stat: bool) -> (Table, Arc<StatFailure>) {
    let provider = Arc::new(StatFailure {
        operator: opendal::Operator::from_config(opendal::services::MemoryConfig::default())
            .unwrap(),
        calls: AtomicUsize::new(0),
        fail_stat,
    });
    let io = FileIOBuilder::new("memory")
        .with_provider(provider.clone())
        .build()
        .unwrap();
    let schema = Schema::builder()
        .column("value", DataType::Int(IntType::new()))
        .option("index-file-in-data-file-dir", "true")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        crate::catalog::Identifier::new("default", "output"),
        "index-test:/table".into(),
        TableSchema::new(0, &schema),
        None,
    );
    (table, provider)
}

/// Both maintenance paths share output ownership, while supplying their own
/// source frames and placement. Never delete a previous snapshot's payload.
#[tokio::test]
async fn output_ownership_and_source_metadata_are_identical_for_pk_and_de() {
    for bucket_local in [false, true] {
        for failure in ["none", "write", "stat", "overflow"] {
            let (table, _) = output_table(failure == "stat");
            let io = table.file_io();
            let source = if bucket_local {
                PrimaryKeyIndexSourceMeta::new(
                    1,
                    vec![PrimaryKeyIndexSourceFile::new("data.parquet".into(), 3).unwrap()],
                )
                .unwrap()
                .serialize()
                .unwrap()
            } else {
                DataEvolutionIndexSourceMeta::new(3).unwrap().serialize()
            };
            let start = if bucket_local { 0 } else { 11 };
            let location = if bucket_local {
                IndexFileLocation::BucketLocal {
                    table_path: table.location(),
                    bucket_path: "index-test:/table/custom/p=a/bucket-3",
                    index_file_in_data_file_dir: true,
                }
            } else {
                IndexFileLocation::Global {
                    table_path: table.location(),
                }
            };
            let path = location.resolve("new.index", None);
            let old_path = location.resolve("old.index", None);
            let file = IndexFileWriter::new(
                &table,
                "btree",
                "new.index".into(),
                location,
                "custom/p=a/bucket-3",
                GlobalIndexMeta {
                    row_range_start: start,
                    row_range_end: start + 2,
                    index_field_id: 0,
                    extra_field_ids: None,
                    source_meta: Some(source.clone()),
                    index_meta: None,
                },
            )
            .await
            .unwrap();
            io.new_output(&old_path)
                .unwrap()
                .write(Bytes::from_static(b"old"))
                .await
                .unwrap();
            let outcome = file
                .write(&table, |output| async move {
                    output.write(Bytes::from_static(b"payload")).await?;
                    if failure == "write" {
                        return Err(Error::UnexpectedError {
                            message: "injected index write failure".into(),
                            source: None,
                        });
                    }
                    Ok(Some(IndexPayload {
                        file_size: (failure == "overflow").then_some(u64::MAX),
                        row_count: 3,
                        index_meta: vec![1, 2, 3],
                    }))
                })
                .await;
            assert_eq!(
                io.new_input(&old_path).unwrap().read().await.unwrap(),
                Bytes::from_static(b"old")
            );
            if failure == "none" {
                let file = outcome.unwrap().unwrap();
                assert_eq!(file.file_size, 7);
                assert_eq!(file.row_count, 3);
                let meta = file.global_index_meta.unwrap();
                assert_eq!(meta.source_meta, Some(source));
                assert_eq!(
                    (meta.row_range_start, meta.row_range_end),
                    (start, start + 2)
                );
                assert_eq!(meta.index_meta, Some(vec![1, 2, 3]));
                assert!(io.exists(&path).await.unwrap());
            } else {
                let err = outcome.unwrap_err();
                if failure == "overflow" {
                    assert!(matches!(err, Error::DataInvalid { .. }));
                } else {
                    assert!(err.to_string().contains("injected index"));
                }
                assert!(
                    !io.exists(&path).await.unwrap(),
                    "private payload must be removed on {failure} failure"
                );
            }
        }
    }
}

#[tokio::test]
async fn sorted_indexes_record_encoded_size_without_reopening_the_file() {
    use crate::spec::ROW_ID_FIELD_NAME;
    use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use std::collections::HashMap;

    for kind in ["btree", "bitmap"] {
        for all_null in [false, true] {
            let (table, provider) = output_table(true);
            let range = RowRange::new(0, 1023);
            let file = IndexFileWriter::new(
                &table,
                kind,
                "new.index".into(),
                IndexFileLocation::Global {
                    table_path: table.location(),
                },
                "",
                GlobalIndexMeta {
                    row_range_start: range.from(),
                    row_range_end: range.to(),
                    index_field_id: 0,
                    extra_field_ids: None,
                    source_meta: None,
                    index_meta: None,
                },
            )
            .await
            .unwrap();
            let batch = RecordBatch::try_from_iter([
                (
                    "value",
                    Arc::new(Int32Array::from_iter(
                        (0..1024).map(|id| (!all_null).then_some(id)),
                    )) as ArrayRef,
                ),
                (
                    ROW_ID_FIELD_NAME,
                    Arc::new(Int64Array::from_iter_values(0..1024)) as ArrayRef,
                ),
            ])
            .unwrap();
            let options = scalar::ScalarIndexOptions::from_options(
                kind,
                &HashMap::from([
                    ("btree-index.block-size".into(), "128b".into()),
                    ("bitmap-index.dictionary-block-size".into(), "128b".into()),
                    (format!("{kind}-index.compression"), "lz4".into()),
                ]),
            )
            .unwrap();
            let field = &table.schema().fields()[0];
            let meta = file
                .write(&table, |output| async move {
                    let batches = Box::pin(futures::stream::iter([Ok(batch)]));
                    scalar::write_payload(batches, output, &[field], range, &options)
                        .await
                        .map(Some)
                })
                .await
                .unwrap()
                .unwrap();
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            let bytes = provider
                .operator
                .read("table/index/new.index")
                .await
                .unwrap();
            assert_eq!(meta.file_size, bytes.len() as i64);
        }
    }
}
