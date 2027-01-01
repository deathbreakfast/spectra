use syn::parse::{Parse, ParseStream};
use syn::{braced, Ident, LitFloat, LitInt, Token};

use super::field::parse_fields;
use super::{rules, skip_comma, spanned_u32, MetricSchemaSpec, SpectraLevelSpec};

impl Parse for MetricSchemaSpec {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let schema_name: Ident = input.parse()?;
        let content;
        braced!(content in input);
        let mut name = None;
        let mut store = None;
        let mut version = None;
        let mut description = None;
        let mut level = None;
        let mut default_sample_rate = None;
        let mut coalesce_ms = None;
        let mut retention_days = None;
        let mut labels = Vec::new();

        while !content.is_empty() {
            let key: Ident = content.parse()?;
            content.parse::<Token![:]>()?;
            match key.to_string().as_str() {
                "name" => {
                    let lit: syn::LitStr = content.parse()?;
                    name = Some(lit.value());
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
                "labels" => {
                    let labels_content;
                    syn::bracketed!(labels_content in content);
                    labels = parse_fields(&labels_content)?;
                }
                "subject" | "warehouse" | "relations" => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "`{key}` is only valid on event schemas (`spectra_schema!`); \
                             a metric that needs history declares a rollup table"
                        ),
                    ));
                }
                _ => {
                    let _ = content.parse::<syn::Expr>();
                }
            }
            skip_comma(&content)?;
        }

        let spec = MetricSchemaSpec {
            schema_name: schema_name.to_string(),
            name: name.ok_or_else(|| syn::Error::new(schema_name.span(), "missing `name:`"))?,
            store,
            version: version
                .ok_or_else(|| syn::Error::new(schema_name.span(), "missing `version:`"))?,
            description,
            level,
            default_sample_rate,
            coalesce_ms,
            retention_days,
            labels,
        };
        rules::check_metric(&spec)?;
        Ok(spec)
    }
}
