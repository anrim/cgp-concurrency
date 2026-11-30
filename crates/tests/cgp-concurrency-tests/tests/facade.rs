use cgp_concurrency::runtime::{HasRuntimeType, RuntimeOf};

struct TestContext;
struct TestRuntime;

impl HasRuntimeType for TestContext {
    type Runtime = TestRuntime;
}

#[test]
fn runtime_reexports_resolve_to_the_selected_type() {
    let _: RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "tokio")]
    let _: cgp_concurrency::tokio::runtime::RuntimeOf<TestContext> = TestRuntime;
    #[cfg(feature = "smol")]
    let _: cgp_concurrency::smol::runtime::RuntimeOf<TestContext> = TestRuntime;
}
