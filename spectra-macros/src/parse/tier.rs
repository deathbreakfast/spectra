//! `subject`, `warehouse` and `relations` on `spectra_schema!`.

use syn::parse::ParseStream;
use syn::{braced, bracketed, Ident, Token};

use super::{skip_comma, spanned_u32, RelationKindSpec, RelationSpec, Spanned, SubjectSpec};

/// `{ field: <ident>, kind: "<str>" }`.
pub(super) fn parse_subject(input: ParseStream) -> syn::Result<SubjectSpec> {
    let content;
    let brace = braced!(content in input);
    let mut field = None;
    let mut kind = None;
    while !content.is_empty() {
        let key: Ident = content.parse()?;
        content.parse::<Token![:]>()?;
        match key.to_string().as_str() {
            "field" => field = Some(content.parse::<Ident>()?),
            "kind" => {
                let lit: syn::LitStr = content.parse()?;
                if lit.value().trim().is_empty() {
                    return Err(syn::Error::new(lit.span(), "subject `kind` can't be empty"));
                }
                kind = Some(lit.value());
            }
            other => {
                return Err(syn::Error::new(
                    key.span(),
                    format!("unknown `subject` key `{other}`; expected field or kind"),
                ))
            }
        }
        skip_comma(&content)?;
    }
    let missing =
        |what: &str| syn::Error::new(brace.span.join(), format!("`subject` needs `{what}:`"));
    Ok(SubjectSpec {
        field: field.ok_or_else(|| missing("field"))?,
        kind: kind.ok_or_else(|| missing("kind"))?,
    })
}

/// `{ keep_days: N }`.
pub(super) fn parse_warehouse(input: ParseStream, key: &Ident) -> syn::Result<Spanned<u32>> {
    let content;
    braced!(content in input);
    let mut keep_days = None;
    while !content.is_empty() {
        let k: Ident = content.parse()?;
        content.parse::<Token![:]>()?;
        match k.to_string().as_str() {
            "keep_days" => keep_days = Some(spanned_u32(&content)?),
            other => {
                return Err(syn::Error::new(
                    k.span(),
                    format!("unknown `warehouse` key `{other}`; expected keep_days"),
                ))
            }
        }
        skip_comma(&content)?;
    }
    keep_days.ok_or_else(|| syn::Error::new(key.span(), "`warehouse` needs `keep_days:`"))
}

/// `[name: { field: <ident>, references: <table>.<field>, kind: <kind> }, ...]`.
pub(super) fn parse_relations(input: ParseStream) -> syn::Result<Vec<RelationSpec>> {
    let list;
    bracketed!(list in input);
    let mut relations = Vec::new();
    while !list.is_empty() {
        let name: Ident = list.parse()?;
        list.parse::<Token![:]>()?;
        let body;
        braced!(body in list);
        let mut field = None;
        let mut target = None;
        let mut kind = None;
        while !body.is_empty() {
            let key: Ident = body.parse()?;
            body.parse::<Token![:]>()?;
            match key.to_string().as_str() {
                "field" => field = Some(body.parse::<Ident>()?),
                "references" => {
                    let table: Ident = body.parse().map_err(|e| references_error(e.span()))?;
                    body.parse::<Token![.]>()
                        .map_err(|_| references_error(table.span()))?;
                    let target_field: Ident =
                        body.parse().map_err(|_| references_error(table.span()))?;
                    target = Some((table.to_string(), target_field));
                }
                "kind" => kind = Some(RelationKindSpec::from_ident(&body.parse::<Ident>()?)?),
                other => {
                    return Err(syn::Error::new(
                        key.span(),
                        format!(
                            "unknown relation key `{other}`; expected field, references, or kind"
                        ),
                    ))
                }
            }
            skip_comma(&body)?;
        }
        let missing =
            |what: &str| syn::Error::new(name.span(), format!("relation `{name}` needs `{what}:`"));
        let field = field.ok_or_else(|| missing("field"))?;
        let (target_table, target_field) = target.ok_or_else(|| missing("references"))?;
        let kind = kind.ok_or_else(|| missing("kind"))?;
        relations.push(RelationSpec {
            name,
            field,
            target_table,
            target_field,
            kind,
        });
        skip_comma(&list)?;
    }
    Ok(relations)
}

fn references_error(span: proc_macro2::Span) -> syn::Error {
    syn::Error::new(span, "`references` must be `table.field`")
}
