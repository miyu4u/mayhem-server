//! Entity 필드의 메타데이터로 GraphQL 출력 및 입력 타입을 생성한다.
//!
//! Entity를 선언하는 crate에서 필드 정보를 수집하고, GraphQL을 구성하는
//! crate에서 그 정보를 받아 타입을 생성한다.

mod field;
mod projection;

use proc_macro::TokenStream;
use quote::quote;
use syn::{Fields, Ident, ItemStruct, parse_macro_input};

/// 이름 있는 구조체의 `#[gql(...)]` 필드를 수집해 타입 생성 매크로를 내보낸다.
///
/// 인자로 받을 식별자가 내보낼 매크로의 이름이다. 이 attribute를 SeaORM의
/// `derive`보다 앞에 두면 `#[gql(...)]`를 제거한 구조체가 SeaORM에 전달된다.
#[proc_macro_attribute]
pub fn graphql_shape(args: TokenStream, input: TokenStream) -> TokenStream {
    let name = parse_macro_input!(args as Ident);
    let mut model = parse_macro_input!(input as ItemStruct);
    let Fields::Named(fields) = &mut model.fields else {
        return syn::Error::new_spanned(&model, "expected a struct with named fields")
            .into_compile_error()
            .into();
    };
    let mut exposed = Vec::new();
    for field in &mut fields.named {
        if field.attrs.iter().any(|attr| attr.path().is_ident("gql")) {
            if let Err(err) = field::ShapeField::parse(field) {
                return err.into_compile_error().into();
            }
            // 소비 crate에는 타입, 필드 설명, GraphQL 매핑만 전달한다.
            let docs_and_mapping = field
                .attrs
                .iter()
                .filter(|attr| attr.path().is_ident("doc") || attr.path().is_ident("gql"));
            let ident = &field.ident;
            let ty = &field.ty;
            exposed.push(quote! { #(#docs_and_mapping)* #ident: #ty, });
            field.attrs.retain(|attr| !attr.path().is_ident("gql"));
        }
    }
    quote! {
        #model

        #[macro_export]
        macro_rules! #name {
            ($($declarations:tt)*) => {
                ::mayhem_graphql::__project! {
                    struct Shape { #(#exposed)* }
                    $($declarations)*
                }
            };
        }
    }
    .into()
}

/// 내보낸 매크로가 이 entry point를 호출하므로 다른 crate에서도 접근할 수 있어야 한다.
#[doc(hidden)]
#[proc_macro]
pub fn __project(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as projection::Projections);
    input
        .expand()
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
