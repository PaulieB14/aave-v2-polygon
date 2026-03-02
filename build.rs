fn main() {
    substreams_ethereum::Abigen::new("LendingPool", "abi/lending_pool.json")
        .expect("Failed to load lending_pool.json")
        .generate()
        .expect("Failed to generate LendingPool bindings")
        .write_to_file("src/abi/lending_pool.rs")
        .expect("Failed to write src/abi/lending_pool.rs");

    substreams_ethereum::Abigen::new(
        "LendingPoolConfigurator",
        "abi/lending_pool_configurator.json",
    )
    .expect("Failed to load lending_pool_configurator.json")
    .generate()
    .expect("Failed to generate LendingPoolConfigurator bindings")
    .write_to_file("src/abi/lending_pool_configurator.rs")
    .expect("Failed to write src/abi/lending_pool_configurator.rs");

    substreams_ethereum::Abigen::new("IncentivesController", "abi/incentives_controller.json")
        .expect("Failed to load incentives_controller.json")
        .generate()
        .expect("Failed to generate IncentivesController bindings")
        .write_to_file("src/abi/incentives_controller.rs")
        .expect("Failed to write src/abi/incentives_controller.rs");
}
