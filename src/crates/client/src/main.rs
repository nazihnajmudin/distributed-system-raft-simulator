mod http;
mod repl;

#[tokio::main]
async fn main() {
    // Start REPL
    repl::run_repl().await;
}