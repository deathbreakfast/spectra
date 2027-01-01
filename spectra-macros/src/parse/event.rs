use syn::parse::{Parse, ParseStream};
use syn::{braced, Ident, LitFloat, LitInt, Token};

use super::field::parse_fields;
use super::tier::{parse_relations, parse_subject, parse_warehouse};
use super::{rules, skip_comma, spanned_u32, EventSchemaSpec, SpectraLevelSpec};

impl Parse for EventSchemaSpec {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let schema_name: Ident = input.parse()?;
        let content;
        braced!(content in input);
        let mut table = None;
        let mut store = None;
        let mut version = None;
        let mut description = None;
        let mut level = None;
        let mut default_sample_rate = None;
        let mut coalesce_ms = None;
        let mut retention_days = None;
        let mut subject = None;
        let mut warehouse_keep_days = None;
        let mut relations = Vec::new();
        let mut fields = Vec::new();

        while !content.is_empty() {
            let key: Ident = content.parse()?;
            content.parse::<Token![:]>()?;
            let key_str = key.to_string();
            match key_str.as_str() {
                "table" => {
                    let lit: syn::LitStr = content.parse()?;
                    table = Some(lit.value());
                }
                "store" => {
                    let lit: syn::LitStr = content.parse()?;
                    store = Some(lit.value());
                }
                "version" => {
                    let lit: syn::LitStr = content.parse()?;
                    version = Some(lit.value());
                }
                "description" => {
                    let lit: syn::LitStr = content.parse()?;
                    description = Some(lit.value());
                }
                "level" => {
                    let ident: Ident = content.parse()?;
                    level = Some(SpectraLevelSpec::from_ident(&ident)?);
                }
                "default_sample_rate" => {
                    let lit: LitFloat = content.parse()?;
                    default_sample_rate = Some(lit.base10_parse::<f64>()?);
                }
                "coalesce_ms" => {
                    let lit: LitInt = content.parse()?;
                    coalesce_ms = Some(lit.base10_parse::<u64>()?);
                }
                "retention_days" => retention_days = Some(spanned_u32(&content)?),
                "subject" => subject = Some(parse_subject(&content)?),
                "warehouse" => warehouse_keep_days = Some(parse_warehouse(&content, &key)?),
                "relations" => relations = parse_relations(&content)?,
                "fields" => {
                    let fields_content;
                    syn::bracketed!(fields_content in content);
                    fields = parse_fields(&fields_content)?;
                }
                _ => {
                    let _ = content.parse::<syn::Expr>();
                    skip_comma(&content)?;
                }
            }
            skip_comma(&content)?;
        }

        if coalesce_ms.is_some() {
            return Err(syn::Error::new(
                schema_name.span(),
                "`coalesce_ms` is only valid on gauge metrics (`spectra_metric!`); \
                 events use level + default_sample_rate only",
            ));
        }

        let spec = EventSchemaSpec {
            schema_name: schema_name.to_string(),
            span: schema_name.span(),
            table: table.ok_or_else(|| syn::Error::new(schema_name.span(), "missing `table:`"))?,
            store,
            version: version
                .ok_or_else(|| syn::Error::new(schema_name.span(), "missing `version:`"))?,
            description,
            level,
            default_sample_rate,
            retention_days,
            subject,
            warehouse_keep_days,
            relations,
            fields,
        };
        rules::check_event(&spec)?;
        Ok(spec)
    }
}
