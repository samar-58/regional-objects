fn main() -> Result<(), Box<dyn std::error::Error>> {
    regional_server::run_from_env(regional_runtime::Registry::builtin())
}
