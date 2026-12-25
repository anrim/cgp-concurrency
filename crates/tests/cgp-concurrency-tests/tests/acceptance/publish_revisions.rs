include!("../../../../main/cgp-concurrency/examples/publish_revisions.rs");

#[test]
fn hypershell_matches_the_named_publishing_policy() {
    use cgp_concurrency::hypershell::hypershell;

    type Publish = SendTo<Symbol!("Publish")>;
    type Review = SendTo<Symbol!("Review")>;
    type FromShell = hypershell! {
        MatchHandlers[Case<Approved, Publish>, Wildcard<Review>]
    };

    let _: PhantomData<Policy> = PhantomData::<FromShell>;
}
