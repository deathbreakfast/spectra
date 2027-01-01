//! Tokens for keys, subjects and relations in a schema's registry entry.

use proc_macro2::{Span, TokenStream};
use quote::quote;
use syn::LitStr;

use crate::parse::{KeyKindSpec, RelationKindSpec, RelationSpec, SubjectSpec};

/// `::spectra::spectra_core::warehouse::relation` as a path prefix.
fn relation_mod() -> TokenStream {
    quote! { ::spectra::spectra_core::warehouse::relation }
}

/// A `KeyKind` variant.
pub fn key_kind_tokens(kind: KeyKindSpec) -> TokenStream {
    let m = relation_mod();
    match kind {
        KeyKindSpec::Id => quote! { #m::KeyKind::Id },
        KeyKindSpec::Pseudonymous => quote! { #m::KeyKind::Pseudonymous },
        KeyKindSpec::Code => quote! { #m::KeyKind::Code },
    }
}

/// `Some(Subject { .. })` or `None`.
pub fn subject_tokens(subject: Option<&SubjectSpec>) -> TokenStream {
    let m = relation_mod();
    match subject {
        Some(s) => {
            let field = LitStr::new(&s.field.to_string(), Span::call_site());
            let kind = LitStr::new(&s.kind, Span::call_site());
            quote! {
                Some(#m::Subject { field: #field.to_string(), kind: #kind.to_string() })
            }
        }
        None => quote! { None },
    }
}

/// One `Relation` declared on `table`.
pub fn relation_tokens(table: &str, r: &RelationSpec) -> TokenStream {
    let m = relation_mod();
    let lit = |s: &str| LitStr::new(s, Span::call_site());
    let name = lit(&r.name.to_string());
    let from_table = lit(table);
    let field = lit(&r.field.to_string());
    let target_table = lit(&r.target_table);
    let target_field = lit(&r.target_field.to_string());
    let kind = match r.kind {
        RelationKindSpec::Inner => quote! { #m::RelationKind::Inner },
        RelationKindSpec::Left => quote! { #m::RelationKind::Left },
        RelationKindSpec::Window => quote! { #m::RelationKind::Window },
        RelationKindSpec::AsOf => quote! { #m::RelationKind::AsOf },
    };
    quote! {
        #m::Relation {
            name: #name.to_string(),
            from_table: #from_table.to_string(),
            field: #field.to_string(),
            target_table: #target_table.to_string(),
            target_field: #target_field.to_string(),
            kind: #kind,
        }
    }
}
