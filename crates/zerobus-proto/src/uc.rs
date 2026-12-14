use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::error::{ProtoError, TableIdentifier};
use crate::schema::{ColumnSchema, ColumnType, TableSchema};

/// Unity Catalog column metadata returned by `GET /api/2.1/unity-catalog/tables/{full_name}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UcColumnInfo {
    pub name: String,
    pub type_text: String,
    pub type_json: String,
    pub type_name: String,
    pub type_precision: i32,
    pub type_scale: i32,
    pub position: usize,
    pub nullable: bool,
    #[serde(default)]
    pub column_masks: Value,
}

/// Unity Catalog table metadata payload returned by `GET /api/2.1/unity-catalog/tables/{full_name}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UcTableInfo {
    pub name: String,
    pub catalog_name: String,
    pub schema_name: String,
    pub full_name: String,
    pub table_type: String,
    pub data_source_format: String,
    pub storage_location: String,
    pub columns: Vec<UcColumnInfo>,
    #[serde(default)]
    pub browse_only: bool,
    #[serde(default)]
    pub cache_version_info: Value,
    #[serde(default)]
    pub catalog_id: String,
    #[serde(default)]
    pub created_at: i64,
    #[serde(default)]
    pub created_by: String,
    #[serde(default)]
    pub data_access_configuration_id: String,
    #[serde(default)]
    pub delta_runtime_properties_kvpairs: Value,
    #[serde(default)]
    pub effective_auto_maintenance_flag: Value,
    #[serde(default)]
    pub effective_predictive_optimization_flag: Value,
    #[serde(default)]
    pub enable_auto_maintenance: String,
    #[serde(default)]
    pub enable_predictive_optimization: String,
    #[serde(default)]
    pub encryption_details: Value,
    #[serde(default)]
    pub etag: String,
    #[serde(default)]
    pub generation: i64,
    #[serde(default)]
    pub metastore_id: String,
    #[serde(default)]
    pub metastore_version: i64,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub properties: Value,
    #[serde(default)]
    pub properties_pairs: Value,
    #[serde(default)]
    pub related_entity_hints: Value,
    #[serde(default)]
    pub row_filters: Value,
    #[serde(default)]
    pub schema_id: String,
    #[serde(default)]
    pub securable_kind: String,
    #[serde(default)]
    pub securable_type: String,
    #[serde(default)]
    pub storage_mode: String,
    #[serde(default)]
    pub storage_routing: String,
    #[serde(default)]
    pub table_id: String,
    #[serde(default)]
    pub updated_at: i64,
    #[serde(default)]
    pub updated_by: String,
}

/// Helper mirroring the Databricks SDK `ProtoSchema::from_uc_json()` contract.
pub struct ProtoSchema;

impl ProtoSchema {
    /// Parse a Unity Catalog `GET /api/2.1/unity-catalog/tables/{full_name}` JSON payload
    /// into a canonical [`TableSchema`].
    pub fn from_uc_json(value: &Value) -> Result<TableSchema, ProtoError> {
        let table = if let Some(full) = value.get("full_name").and_then(Value::as_str) {
            TableIdentifier::parse(full)?
        } else {
            let catalog = value
                .get("catalog_name")
                .and_then(Value::as_str)
                .ok_or_else(|| ProtoError::InvalidSchema("missing catalog_name".into()))?;
            let schema = value
                .get("schema_name")
                .and_then(Value::as_str)
                .ok_or_else(|| ProtoError::InvalidSchema("missing schema_name".into()))?;
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| ProtoError::InvalidSchema("missing table name".into()))?;
            TableIdentifier {
                catalog: catalog.to_string(),
                schema: schema.to_string(),
                table: name.to_string(),
            }
        };

        let raw_cols = value
            .get("columns")
            .and_then(Value::as_array)
            .ok_or_else(|| ProtoError::InvalidSchema("UC table JSON missing 'columns'".into()))?;

        let mut indexed: Vec<(usize, ColumnSchema)> = Vec::with_capacity(raw_cols.len());
        for (fallback_pos, col) in raw_cols.iter().enumerate() {
            let name = col
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| ProtoError::InvalidSchema("UC column missing 'name'".into()))?
                .to_string();

            let type_str = col
                .get("type_name")
                .or_else(|| col.get("type_text"))
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    ProtoError::InvalidSchema(format!("UC column '{name}' missing type_name"))
                })?;
            let col_type = ColumnType::parse(type_str)?;

            let nullable = col
                .get("nullable")
                .and_then(Value::as_bool)
                .or_else(|| {
                    col.get("type_json")
                        .and_then(Value::as_str)
                        .and_then(|tj| serde_json::from_str::<Value>(tj).ok())
                        .and_then(|v| v.get("nullable").and_then(Value::as_bool))
                })
                .unwrap_or(true);

            let pos = col
                .get("position")
                .and_then(Value::as_u64)
                .map(|p| p as usize)
                .unwrap_or(fallback_pos);

            indexed.push((
                pos,
                ColumnSchema {
                    name,
                    col_type,
                    nullable,
                },
            ));
        }

        indexed.sort_by_key(|(pos, _)| *pos);
        let columns = indexed.into_iter().map(|(_, c)| c).collect();

        Ok(TableSchema { table, columns })
    }
}

impl TableSchema {
    /// Serialize this schema into a Unity Catalog `GET /api/2.1/unity-catalog/tables/{full_name}` payload.
    pub fn to_uc_table_info(&self, storage_location: &str) -> UcTableInfo {
        let columns = self
            .columns
            .iter()
            .enumerate()
            .map(|(position, col)| {
                let sql_name = col.col_type.sql_name();
                let type_text = sql_name.to_ascii_lowercase();
                let uc_type_name = match col.col_type {
                    ColumnType::BigInt => "LONG",
                    _ => sql_name,
                };
                let json_type = match col.col_type {
                    ColumnType::BigInt => "long",
                    _ => type_text.as_str(),
                };
                let type_json = json!({
                    "name": col.name,
                    "type": json_type,
                    "nullable": col.nullable,
                    "metadata": {}
                })
                .to_string();

                UcColumnInfo {
                    name: col.name.clone(),
                    type_text,
                    type_json,
                    type_name: uc_type_name.to_string(),
                    type_precision: 0,
                    type_scale: 0,
                    position,
                    nullable: col.nullable,
                    column_masks: json!({}),
                }
            })
            .collect();

        let props = json!({
            "delta.minReaderVersion": "1",
            "delta.minWriterVersion": "2",
        });

        UcTableInfo {
            name: self.table.table.clone(),
            catalog_name: self.table.catalog.clone(),
            schema_name: self.table.schema.clone(),
            full_name: self.table.full_name(),
            table_type: "MANAGED".to_string(),
            data_source_format: "DELTA".to_string(),
            storage_location: storage_location.to_string(),
            columns,
            browse_only: false,
            cache_version_info: json!({ "metastore_version": 1 }),
            catalog_id: "00000000-0000-0000-0000-000000000001".to_string(),
            created_at: 1_797_193_362_310,
            created_by: "zerobusd".to_string(),
            data_access_configuration_id: "00000000-0000-0000-0000-000000000000".to_string(),
            delta_runtime_properties_kvpairs: json!({}),
            effective_auto_maintenance_flag: json!({
                "inherited_from_name": "local_metastore",
                "inherited_from_type": "METASTORE",
                "value": "ENABLE"
            }),
            effective_predictive_optimization_flag: json!({
                "inherited_from_name": "local_metastore",
                "inherited_from_type": "METASTORE",
                "value": "ENABLE"
            }),
            enable_auto_maintenance: "INHERIT".to_string(),
            enable_predictive_optimization: "INHERIT".to_string(),
            encryption_details: json!({ "dmk_encryption_details": {} }),
            etag: "zerobus-local-v1".to_string(),
            generation: 0,
            metastore_id: "00000000-0000-0000-0000-000000000002".to_string(),
            metastore_version: 1,
            owner: "zerobusd".to_string(),
            properties: props.clone(),
            properties_pairs: json!({ "properties": props }),
            related_entity_hints: json!({
                "policy": { "exists": false },
                "tag": { "exists": false }
            }),
            row_filters: json!({}),
            schema_id: "00000000-0000-0000-0000-000000000003".to_string(),
            securable_kind: "TABLE_DB_STORAGE".to_string(),
            securable_type: "TABLE".to_string(),
            storage_mode: "DEFAULT_STORAGE".to_string(),
            storage_routing: "USE_PROXY".to_string(),
            table_id: "00000000-0000-0000-0000-000000000004".to_string(),
            updated_at: 1_797_193_362_310,
            updated_by: "zerobusd".to_string(),
        }
    }
}
