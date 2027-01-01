use syn::parse::ParseStream;
use syn::{braced, Ident, LitInt, Token};

use super::{skip_comma, FieldSpec, KeyKindSpec};

/// Parses `name: { r#type: T, classification: { ... } }, ...` for event fields and metric
/// labels.
pub(super) fn parse_fields(input: ParseStream) -> syn::Result<Vec<FieldSpec>> {
    let mut fields = Vec::new();
    while !input.is_empty() {
        let name: Ident = input.parse()?;
        input.parse::<Token![:]>()?;
        let field_content;
        braced!(field_content in input);
        let mut field = FieldSpec {
            name: name.to_string(),
            span: name.span(),
            rust_type: "String".to_string(),
            pii: false,
            safe_for_console: true,
            retention_days: None,
            key: None,
            purpose: None,
        };

        while !field_content.is_empty() {
            let key: Ident = field_content.parse()?;
            field_content.parse::<Token![:]>()?;
            match key.to_string().as_str() {
                "type" | "r#type" => {
                    if let Ok(ident) = field_content.parse::<Ident>() {
                        field.rust_type = if ident == "Option" {
                            parse_option_inner(&field_content, &ident)?
                        } else {
                            ident.to_string()
                        };
                    } else {
                        let _ = field_content.parse::<syn::Expr>();
                    }
                }
                "classification" => parse_classification(&field_content, &mut field)?,
                _ => {
                    let _ = field_content.parse::<syn::Expr>();
                }
            }
            skip_comma(&field_content)?;
        }

        fields.push(field);
        skip_comma(input)?;
    }
    Ok(fields)
}

fn parse_classification(input: ParseStream, field: &mut FieldSpec) -> syn::Result<()> {
    let class_content;
    braced!(class_content in input);
    while !class_content.is_empty() {
        let ck: Ident = class_content.parse()?;
        class_content.parse::<Token![:]>()?;
        match ck.to_string().as_str() {
            "pii" => {
                let lit: syn::LitBool = class_content.parse()?;
                field.pii = lit.value;
            }
            "safe_for_console" => {
                let lit: syn::LitBool = class_content.parse()?;
                field.safe_for_console = lit.value;
            }
            "retention_days" => {
                let lit: LitInt = class_content.parse()?;
                field.retention_days = Some(lit.base10_parse::<u32>()?);
            }
            "key" => {
                let ident: Ident = class_content.parse()?;
                field.key = Some(KeyKindSpec::from_ident(&ident)?);
            }
            "purpose" => {
                let lit: syn::LitStr = class_content.parse()?;
                if lit.value().trim().is_empty() {
                    return Err(syn::Error::new(lit.span(), "`purpose` can't be empty"));
                }
                field.purpose = Some(lit.value());
            }
            _ => {
                let _ = class_content.parse::<syn::Expr>();
            }
        }
        skip_comma(&class_content)?;
    }
    Ok(())
}

/// Parse the `<T>` after `Option` and return `Option<T>`; `T` must be a scalar field type.
fn parse_option_inner(input: ParseStream, option: &Ident) -> syn::Result<String> {
    if !input.peek(Token![<]) {
        return Err(syn::Error::new(
            option.span(),
            "`Option` needs an inner type, e.g. `Option<i64>`",
        ));
    }
    input.parse::<Token![<]>()?;
    let inner: Ident = input.parse()?;
    match inner.to_string().as_str() {
        "String" | "i64" | "f64" | "bool" => {}
        other => {
            return Err(syn::Error::new(
                inner.span(),
                format!(
                    "unsupported optional field type `{other}`; expected String, i64, f64, or bool"
                ),
            ))
        }
    }
    input.parse::<Token![>]>()?;
    Ok(format!("Option<{inner}>"))
}
