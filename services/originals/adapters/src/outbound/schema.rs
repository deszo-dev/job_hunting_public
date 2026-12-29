diesel::table! {
    originals (id) {
        id -> Uuid,
        platform -> Text,
        source -> Text,
        external_id -> Nullable<Text>,
        url -> Nullable<Text>,
        #[sql_name = "type"]
        kind -> Text,
        content_type -> Text,
        published_at -> Nullable<Timestamptz>,
        source_updated_at -> Nullable<Timestamptz>,
        created_at -> Timestamptz,
        updated_at -> Timestamptz,
        hash -> Bytea,
        size -> Int8,
        update_count -> Int8,
    }
}

diesel::table! {
    original_contents (original_id) {
        original_id -> Uuid,
        content -> Bytea,
    }
}

diesel::table! {
    original_attachments (id) {
        id -> Uuid,
        original_id -> Uuid,
        file_id -> Text,
        filename -> Nullable<Text>,
        content_type -> Nullable<Text>,
        hash -> Bytea,
        size -> Int8,
    }
}

diesel::allow_tables_to_appear_in_same_query!(originals, original_contents);
