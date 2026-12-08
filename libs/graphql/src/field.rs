//! Entity 필드의 노출 범위와 용도별 GraphQL 타입을 결정한다.

use proc_macro2::TokenStream;
use quote::{ToTokens, quote};
use syn::{
    Attribute, Field, GenericArgument, Ident, PathArguments, Result, Type, spanned::Spanned,
};

/// 저장 타입을 GraphQL 필드 타입으로 바꾸는 규칙.
#[derive(Default)]
enum Scalar {
    /// 원본 타입을 그대로 사용한다.
    #[default]
    Identity,
    /// 저장된 식별자를 문자열 기반의 GraphQL `ID`로 노출한다.
    Id,
    /// 숫자 타입을 유지하면서 GraphQL에서 문자열로 주고받는다.
    StringNumber,
    /// JSON 값을 `async_graphql::Json`으로 감싼다.
    Json,
}

/// 원본 필드 하나에서 출력·생성·수정 타입을 파생하는 데 필요한 정보.
pub(crate) struct ShapeField<'a> {
    /// `PickInput`과 모델 변환에서 사용하는 원본 필드 이름.
    pub(crate) source: &'a Ident,
    /// `name` 지정이 반영된 생성 구조체의 필드 이름.
    name: Ident,
    /// 생성된 GraphQL 필드 설명으로 전달할 원본 문서 주석.
    docs: Vec<&'a Attribute>,
    /// 용도별 래퍼를 적용하기 전의 타입. `Option<T>` 필드에서는 `T`를 가리킨다.
    ty: &'a Type,
    /// 원본이 `Option<T>`로 선언되어 있는지 표시한다.
    nullable: bool,
    scalar: Scalar,
    /// `Output`의 필드 목록에 이 필드를 포함할지 결정한다.
    pub(crate) output: bool,
    /// `PickInput`에서 이 필드를 선택할 수 있는지 결정한다.
    pub(crate) input: bool,
    /// 비-null 저장 필드도 생성 입력에서 생략할 수 있게 한다.
    create_optional: bool,
    /// 수정 시 필드 생략과 명시적 `null`을 구분한다.
    tri_state: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum View {
    /// 저장된 값의 null 허용 여부를 반영하는 출력.
    Output,
    /// 저장 모델의 null 허용 여부와 입력 생략 정책을 반영하는 생성 입력.
    Create,
    /// 필드별 생략 및 `null` 정책을 적용하는 수정 입력.
    Patch,
}

impl<'a> ShapeField<'a> {
    /// 필드의 `#[gql(...)]`와 문서 주석을 읽고 옵션 조합을 검증한다.
    pub(crate) fn parse(field: &'a Field) -> Result<Self> {
        let source = field.ident.as_ref().expect("named field");
        let inner = option_inner(&field.ty);
        let mut shape = Self {
            source,
            name: source.clone(),
            docs: Vec::new(),
            ty: inner.unwrap_or(&field.ty),
            nullable: inner.is_some(),
            scalar: Scalar::Identity,
            output: false,
            input: false,
            create_optional: false,
            tri_state: false,
        };
        let mut seen = std::collections::HashSet::new();
        for attr in &field.attrs {
            if attr.path().is_ident("doc") {
                shape.docs.push(attr);
            }
            if !attr.path().is_ident("gql") {
                continue;
            }
            attr.parse_nested_meta(|meta| {
                let key = meta.path.require_ident()?.to_string();
                if !seen.insert(key.clone()) {
                    return Err(meta.error("duplicate GraphQL field option"));
                }
                match key.as_str() {
                    "output" => shape.output = true,
                    "input" => shape.input = true,
                    "create_optional" => shape.create_optional = true,
                    "name" => shape.name = meta.value()?.parse()?,
                    "scalar" => {
                        let scalar: Ident = meta.value()?.parse()?;
                        shape.scalar = match scalar.to_string().as_str() {
                            "Id" => Scalar::Id,
                            "StringNumber" => Scalar::StringNumber,
                            "Json" => Scalar::Json,
                            _ => {
                                return Err(syn::Error::new(
                                    scalar.span(),
                                    "expected Id, StringNumber or Json",
                                ));
                            }
                        };
                    }
                    "patch" => {
                        let mode: Ident = meta.value()?.parse()?;
                        if mode != "TriState" {
                            return Err(syn::Error::new(mode.span(), "expected TriState"));
                        }
                        shape.tri_state = true;
                    }
                    _ => return Err(meta.error("unknown GraphQL field option")),
                }
                Ok(())
            })?;
        }
        if !shape.output && !shape.input {
            return Err(syn::Error::new(field.span(), "expected output or input"));
        }
        if (shape.create_optional || shape.tri_state) && !shape.input {
            return Err(syn::Error::new(
                field.span(),
                "input is required for input options",
            ));
        }
        if shape.tri_state && !shape.nullable {
            return Err(syn::Error::new(
                field.span(),
                "TriState requires an Option field",
            ));
        }
        Ok(shape)
    }

    /// 스칼라 매핑과 용도별 래퍼를 적용한 구조체 필드 선언을 생성한다.
    pub(crate) fn declaration(&self, view: View) -> TokenStream {
        let name = &self.name;
        let docs = &self.docs;
        let ty = self.ty;
        let ty = match self.scalar {
            Scalar::Identity => ty.to_token_stream(),
            Scalar::Id => quote!(::async_graphql::ID),
            Scalar::StringNumber => quote!(::async_graphql::StringNumber<#ty>),
            Scalar::Json => quote!(::async_graphql::Json<::serde_json::Value>),
        };
        // TriState는 필드 생략, 명시적 null, 값 전달을 각각 구분한다.
        let ty = match view {
            View::Patch if self.tri_state => quote!(::async_graphql::MaybeUndefined<#ty>),
            View::Patch => quote!(::core::option::Option<#ty>),
            View::Create if self.create_optional || self.nullable => {
                quote!(::core::option::Option<#ty>)
            }
            View::Output if self.nullable => quote!(::core::option::Option<#ty>),
            _ => ty,
        };
        quote!(#(#docs)* pub #name: #ty,)
    }

    /// `From<Model>`에서 원본 필드를 이동하고 필요한 경우 스칼라로 변환한다.
    pub(crate) fn assignment(&self) -> TokenStream {
        let name = &self.name;
        let source = self.source;
        let value = quote!(model.#source);
        let convert = match self.scalar {
            Scalar::Identity => return quote!(#name: #value,),
            Scalar::Id => quote!(|value| ::async_graphql::ID(value.to_string())),
            Scalar::StringNumber => quote!(::async_graphql::StringNumber),
            Scalar::Json => quote!(::async_graphql::Json),
        };
        if self.nullable {
            quote!(#name: #value.map(#convert),)
        } else if matches!(self.scalar, Scalar::Id) {
            quote!(#name: ::async_graphql::ID(#value.to_string()),)
        } else {
            quote!(#name: #convert(#value),)
        }
    }
}

// proc macro가 받는 것은 타입 구문이므로 경로 끝의 Option<T> 표기를 검사한다.
fn option_inner(ty: &Type) -> Option<&Type> {
    let Type::Path(ty) = ty else {
        return None;
    };
    let option = ty.path.segments.last()?;
    if option.ident != "Option" {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &option.arguments else {
        return None;
    };
    match args.args.first()? {
        GenericArgument::Type(inner) if args.args.len() == 1 => Some(inner),
        _ => None,
    }
}
