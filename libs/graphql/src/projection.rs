//! 소비 모듈의 `Output`, `PickInput`, `Partial` 선언을 Rust 구조체로 변환한다.

use std::collections::{HashMap, HashSet};

use proc_macro2::TokenStream;
use quote::quote;
use syn::{
    Error, Fields, Ident, ItemStruct, Path, Result, Token, parenthesized,
    parse::{Parse, ParseStream},
};

use crate::field::{ShapeField, View};

mod keyword {
    syn::custom_keyword!(model);
    syn::custom_keyword!(object);
    syn::custom_keyword!(input);
    syn::custom_keyword!(Output);
    syn::custom_keyword!(PickInput);
    syn::custom_keyword!(Partial);
}

/// 필드 메타데이터와 소비 모듈의 타입 생성 요청을 담은 매크로 입력.
pub(crate) struct Projections {
    /// entity 매크로가 필드 메타데이터를 전달하기 위해 구성한 임시 구조체.
    shape: ItemStruct,
    /// 생성된 `From` 구현이 변환 대상으로 받는 원본 모델 경로.
    model: Path,
    /// `Partial`이 앞선 선언을 참조할 수 있도록 입력 순서를 유지한다.
    declarations: Vec<Declaration>,
}

/// 요청된 GraphQL 타입 하나를 생성하는 선언.
enum Declaration {
    /// 출력에 등록된 필드로 지정한 이름의 객체를 생성한다.
    Output(Ident),
    /// 생성할 입력 타입 이름과 선택할 원본 필드 이름 목록을 담는다.
    Pick(Ident, Vec<Ident>),
    /// 생성할 수정 입력 타입 이름과 기반 `PickInput` 타입 이름을 담는다.
    Partial(Ident, Ident),
}

impl Parse for Projections {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let shape = input.parse()?;
        input.parse::<keyword::model>()?;
        let model = input.parse()?;
        input.parse::<Token![;]>()?;
        let mut declarations = Vec::new();
        while !input.is_empty() {
            declarations.push(input.parse()?);
        }
        Ok(Self {
            shape,
            model,
            declarations,
        })
    }
}

impl Parse for Declaration {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let lookahead = input.lookahead1();
        let declaration = if lookahead.peek(keyword::object) {
            input.parse::<keyword::object>()?;
            let name = input.parse()?;
            input.parse::<Token![=]>()?;
            input.parse::<keyword::Output>()?;
            Self::Output(name)
        } else if lookahead.peek(keyword::input) {
            input.parse::<keyword::input>()?;
            let name = input.parse()?;
            input.parse::<Token![=]>()?;
            let lookahead = input.lookahead1();
            let args;
            if lookahead.peek(keyword::PickInput) {
                input.parse::<keyword::PickInput>()?;
                parenthesized!(args in input);
                Self::Pick(
                    name,
                    args.parse_terminated(Ident::parse, Token![,])?
                        .into_iter()
                        .collect(),
                )
            } else if lookahead.peek(keyword::Partial) {
                input.parse::<keyword::Partial>()?;
                parenthesized!(args in input);
                let base = args.parse()?;
                if !args.is_empty() {
                    return Err(args.error("expected one input type"));
                }
                Self::Partial(name, base)
            } else {
                return Err(lookahead.error());
            }
        } else {
            return Err(lookahead.error());
        };
        input.parse::<Token![;]>()?;
        Ok(declaration)
    }
}

impl Projections {
    /// 선언 순서대로 필드를 선택하고 출력·입력 구조체의 토큰을 생성한다.
    pub(crate) fn expand(self) -> Result<TokenStream> {
        let Fields::Named(fields) = &self.shape.fields else {
            return Err(Error::new_spanned(&self.shape, "expected named fields"));
        };
        let fields = fields
            .named
            .iter()
            .map(ShapeField::parse)
            .collect::<Result<Vec<_>>>()?;
        let output: Vec<_> = fields.iter().filter(|field| field.output).collect();
        // PickInput은 생성된 필드 이름이 아니라 entity의 원본 이름으로 조회한다.
        let allowed: HashMap<_, _> = fields
            .iter()
            .filter(|field| field.input)
            .map(|field| (field.source, field))
            .collect();
        // Partial은 앞서 선언한 PickInput의 필드 선택과 순서를 재사용한다.
        let mut picks = HashMap::new();
        let mut generated = TokenStream::new();
        for declaration in &self.declarations {
            let tokens = match declaration {
                Declaration::Output(name) => self.output(name, &output)?,
                Declaration::Pick(name, ids) => {
                    let mut seen = HashSet::new();
                    let mut fields = Vec::new();
                    for id in ids {
                        if !seen.insert(id) {
                            return Err(Error::new(id.span(), "field is already selected"));
                        }
                        fields.push(*allowed.get(id).ok_or_else(|| {
                            Error::new(id.span(), "field is not enabled for GraphQL input")
                        })?);
                    }
                    let tokens = input_type(name, &fields, View::Create)?;
                    picks.insert(name, fields);
                    tokens
                }
                Declaration::Partial(name, base) => {
                    let fields = picks.get(base).ok_or_else(|| {
                        Error::new(base.span(), "expected a preceding PickInput declaration")
                    })?;
                    input_type(name, fields, View::Patch)?
                }
            };
            generated.extend(tokens);
        }
        Ok(generated)
    }

    /// 출력 구조체와 원본 모델에서 해당 구조체로 변환하는 `From` 구현을 생성한다.
    fn output(&self, name: &Ident, fields: &[&ShapeField<'_>]) -> Result<TokenStream> {
        if fields.is_empty() {
            return Err(Error::new(
                name.span(),
                "GraphQL object requires output fields",
            ));
        }
        let model = &self.model;
        let declarations = fields.iter().map(|field| field.declaration(View::Output));
        let assignments = fields.iter().map(|field| field.assignment());
        Ok(quote! {
            #[derive(Clone, Debug, ::async_graphql::SimpleObject)]
            pub struct #name { #(#declarations)* }

            impl ::core::convert::From<#model> for #name {
                fn from(model: #model) -> Self {
                    Self { #(#assignments)* }
                }
            }
        })
    }
}

/// 선택한 필드에 생성 또는 수정 규칙을 적용해 `InputObject`를 생성한다.
fn input_type(name: &Ident, fields: &[&ShapeField<'_>], view: View) -> Result<TokenStream> {
    if fields.is_empty() {
        return Err(Error::new(
            name.span(),
            "GraphQL input requires selected fields",
        ));
    }
    let fields = fields.iter().map(|field| field.declaration(view));
    Ok(quote! {
        #[derive(::async_graphql::InputObject)]
        pub struct #name { #(#fields)* }
    })
}
