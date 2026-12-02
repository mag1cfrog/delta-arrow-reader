//! Compare map generators across Arrow entry layouts.
#[path = "support/map_entry_layouts.rs"]
mod layouts;

#[tokio::test]
async fn map_generators_use_the_fields_they_execute()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    layouts::check_forms(&["explode", "explode_outer", "posexplode", "posexplode_outer"]).await
}
