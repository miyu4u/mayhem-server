use std::num::NonZeroI64;

macro_rules! opaque_id {
    ($($name:ident),+ $(,)?) => {
        $(
            #[derive(Clone, Debug, PartialEq, Eq, Hash)]
            pub struct $name(String);

            impl $name {
                pub fn new(value: impl Into<String>) -> Self {
                    Self(value.into())
                }

                pub fn as_str(&self) -> &str {
                    &self.0
                }

                pub fn into_string(self) -> String {
                    self.0
                }
            }
        )+
    };
}

opaque_id!(
    DeliveryId,
    MessageId,
    PrincipalId,
    RequestId,
    SessionId,
    WorkspaceKey,
);

macro_rules! positive_counter {
    ($($name:ident),+ $(,)?) => {
        $(
            #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
            pub struct $name(NonZeroI64);

            impl $name {
                pub fn new(value: i64) -> Option<Self> {
                    NonZeroI64::new(value).filter(|value| value.get() > 0).map(Self)
                }

                pub fn get(self) -> i64 {
                    self.0.get()
                }
            }
        )+
    };
}

positive_counter!(Incarnation, Version);
