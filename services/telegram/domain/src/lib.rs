pub mod load;
pub mod registry;

#[derive(Debug, PartialEq, Eq)]
pub enum Session {
    Restored,
    Created,
}
