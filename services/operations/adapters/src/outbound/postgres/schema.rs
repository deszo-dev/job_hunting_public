// @generated automatically by Diesel CLI.

diesel::table! {
    operations (operation_id) {
        operation_id -> Uuid,
        request_id -> Text,
        registry_version -> Text,
        message_id -> Uuid,
        created_at -> Timestamptz,
        expires_at -> Timestamptz,
        command_published_at -> Nullable<Timestamptz>,
        status -> Text,
        revision -> Numeric,
        observed_at -> Timestamptz,
        started_at -> Nullable<Timestamptz>,
        finished_at -> Nullable<Timestamptz>,
        processed -> Numeric,
        total -> Nullable<Numeric>,
        details_type -> Nullable<Text>,
        details_value -> Nullable<Bytea>,
        error_code -> Nullable<Int4>,
        error_message -> Nullable<Text>,
    }
}
