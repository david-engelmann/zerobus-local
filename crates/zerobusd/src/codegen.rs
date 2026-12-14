use std::path::{Path, PathBuf};

use prost::Message;
use zerobus_proto::{to_pascal_case, TableIdentifier, TableSchema};

/// Paths of generated offline codegen artifacts.
#[derive(Debug, Clone)]
pub struct GeneratedArtifacts {
    pub proto_path: PathBuf,
    pub rust_path: PathBuf,
    pub descriptor_path: PathBuf,
}

/// Generate `.proto` (proto2), `.rs`, and binary `FileDescriptorSet` `.descriptor.pb` offline.
pub fn generate_artifacts(
    ddl_path: Option<&Path>,
    json_path: Option<&Path>,
    table_name: &str,
    out_dir: &Path,
) -> Result<GeneratedArtifacts, String> {
    let table_id = TableIdentifier::parse(table_name).map_err(|e| e.to_string())?;
    let schema = match (ddl_path, json_path) {
        (Some(ddl), _) => {
            let raw = std::fs::read_to_string(ddl)
                .map_err(|e| format!("failed reading DDL {}: {e}", ddl.display()))?;
            TableSchema::from_sql_ddl(&raw, Some(&table_id)).map_err(|e| e.to_string())?
        }
        (None, Some(json)) => {
            let raw = std::fs::read_to_string(json)
                .map_err(|e| format!("failed reading JSON schema {}: {e}", json.display()))?;
            let val: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| format!("invalid JSON schema {}: {e}", json.display()))?;
            TableSchema::from_json_schema(&val, Some(&table_id)).map_err(|e| e.to_string())?
        }
        (None, None) => {
            return Err("either --ddl or --json must be provided to codegen".to_string());
        }
    };

    std::fs::create_dir_all(out_dir)
        .map_err(|e| format!("failed creating {}: {e}", out_dir.display()))?;

    let base_name = sanitize_file_stem(&table_id.table);
    let proto_path = out_dir.join(format!("{base_name}.proto"));
    let rust_path = out_dir.join(format!("{base_name}.rs"));
    let descriptor_path = out_dir.join(format!("{base_name}.descriptor.pb"));

    let proto_src = schema.to_proto2_source();
    std::fs::write(&proto_path, proto_src)
        .map_err(|e| format!("failed writing {}: {e}", proto_path.display()))?;

    let rust_src = render_rust_record_struct(&schema);
    std::fs::write(&rust_path, rust_src)
        .map_err(|e| format!("failed writing {}: {e}", rust_path.display()))?;

    let fds = schema.to_proto_file_descriptor_set();
    let fds_bytes = fds.encode_to_vec();
    std::fs::write(&descriptor_path, fds_bytes)
        .map_err(|e| format!("failed writing {}: {e}", descriptor_path.display()))?;

    Ok(GeneratedArtifacts {
        proto_path,
        rust_path,
        descriptor_path,
    })
}

fn render_rust_record_struct(schema: &TableSchema) -> String {
    let struct_name = to_pascal_case(&schema.table.table);
    let mut out = format!(
        "// Auto-generated offline by `zerobusd codegen` for `{}`\n\n\
        #[derive(Clone, PartialEq, ::prost::Message, ::serde::Serialize, ::serde::Deserialize)]\n\
        pub struct {struct_name} {{\n",
        schema.table.full_name()
    );

    for (idx, col) in schema.columns.iter().enumerate() {
        let tag = idx + 1;
        let rust_ty = col.col_type.rust_type_name();
        let prost_kind = col.col_type.proto2_type_name();
        let (label_attr, field_ty) = if col.nullable {
            ("optional", format!("::core::option::Option<{rust_ty}>"))
        } else {
            ("required", rust_ty.to_string())
        };
        out.push_str(&format!(
            "    #[prost({prost_kind}, {label_attr}, tag = \"{tag}\")]\n\
            \x20   pub {}: {field_ty},\n",
            col.name
        ));
    }
    out.push_str("}\n");
    out
}

fn sanitize_file_stem(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect()
}
