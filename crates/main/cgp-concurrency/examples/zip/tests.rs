use super::*;

#[test]
fn checked_zip_rejects_either_mismatch_without_reading() {
    let mut hosts = ["api", "docs"].into_iter();
    let mut ports = [443].into_iter();
    assert!(zip_exact(&mut hosts, &mut ports).is_err());
    assert!(zip_exact(&mut ports, &mut hosts).is_err());
    assert_eq!(hosts.as_slice(), ["api", "docs"]);
    assert_eq!(ports.as_slice(), [443]);
}

#[test]
fn checked_zip_pairs_the_remaining_inputs() {
    let app = App {
        map_limit: NonZeroUsize::MIN,
    };
    let mut hosts = ["used", "api", "docs"].into_iter();
    hosts.next();
    let pairs = zip_exact(hosts, [443, 8080].into_iter()).unwrap();
    let endpoints = block_on(CollectMap::<Endpoint>::compute_async(
        &app,
        PhantomData::<()>,
        stream::iter(pairs),
    ));
    assert_eq!(endpoints, [Ok("api:443".into()), Ok("docs:8080".into())]);
}

#[test]
fn checked_zip_accepts_two_empty_inputs_but_rejects_one_empty_side() {
    assert!(zip_exact(0..0, 0..0).unwrap().next().is_none());
    assert!(zip_exact(0..0, 0..1).is_err());
}
