//! Public checks API pilot on synthetic data.

mod api;

#[servlet::main]
async fn main() -> servlet::task::Result {
    api::app()?.run().await?;
    Ok(())
}
