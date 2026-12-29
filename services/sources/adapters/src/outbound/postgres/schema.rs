// @generated automatically by Diesel CLI.

diesel::table! {
    registry_entries (version, position) {
        version -> Text,
        size -> Int4,
        position -> Int4,
        platform -> Text,
        address -> Text,
        source_id -> Nullable<Text>,
    }
}

diesel::table! {
    registry_versions (version) {
        version -> Text,
        publication -> Int8,
        size -> Int4,
    }
}

diesel::allow_tables_to_appear_in_same_query!(registry_entries, registry_versions,);
