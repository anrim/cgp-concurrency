//! Build, test, sign and publish a Rust CLI to a disposable loopback registry.
//! See README.md for prerequisites. All tool calls live in tools.sh.
extern crate cgp_core as cgp;

mod tools;

use core::pin::pin;
use std::io;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::{CanHandle, PipeHandlers};
use futures_lite::StreamExt;
use tools::Tools;

struct Release;

#[rustfmt::skip]
type ReleaseBuild = PipeHandlers<Product![
    BuildReleaseImage,
    ParallelHandlers<Product![
        SmokeTest,
        IntegrationTest,
        PipeHandlers<Product![StageImage, ReadRegistryDigest]>,
    ]>,
    ApproveImage,
    SignImage,
    PublishImage,
]>;

#[derive(HasField)]
struct App {
    tools: Tools,
}

impl HasErrorType for App {
    type Error = io::Error;
}

delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        #[check_params((Release, Destination))]
        HandlerComponent: ReleaseBuild,
    }
}

#[derive(Clone)]
struct Destination {
    repository: String,
    tag: String,
}

#[derive(Clone, PartialEq, Eq)]
struct Digest(String);

// Each branch only needs a small handle to the same local OCI manifest.
#[derive(Clone, HasField)]
struct BuiltImage {
    image: Digest,
    destination: Destination,
}

#[cgp_auto_getter]
trait HasImage {
    fn image(&self) -> &Digest;
}

#[cgp_auto_getter]
trait HasDestination {
    fn destination(&self) -> &Destination;
}

struct SmokePassed(Digest);
struct IntegrationPassed(Digest);

struct Candidate {
    reference: String,
    destination: Destination,
}

struct StagedImage {
    digest: Digest,
    destination: Destination,
}

struct ApprovedImage(StagedImage);
struct SignedImage(StagedImage);

#[cgp_impl(new BuildReleaseImage)]
#[use_type(HasErrorType.Error = io::Error)]
impl Handler<Release, Destination> {
    type Output = BuiltImage;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        destination: Destination,
        #[implicit] tools: &Tools,
    ) -> io::Result<BuiltImage> {
        let image = Digest(tools.run("build", &[]).await?);
        Ok(BuiltImage { image, destination })
    }
}

#[cgp_impl(new SmokeTest)]
#[use_type(HasErrorType.Error = io::Error)]
impl<Input: HasImage> Handler<Release, Input> {
    type Output = SmokePassed;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        input: Input,
        #[implicit] tools: &Tools,
    ) -> io::Result<SmokePassed> {
        let image = input.image();
        tools.run("smoke", &[&image.0]).await?;
        Ok(SmokePassed(image.clone()))
    }
}

#[cgp_impl(new IntegrationTest)]
#[use_type(HasErrorType.Error = io::Error)]
impl<Input: HasImage> Handler<Release, Input> {
    type Output = IntegrationPassed;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        input: Input,
        #[implicit] tools: &Tools,
    ) -> io::Result<IntegrationPassed> {
        let image = input.image();
        tools.run("integration", &[&image.0]).await?;
        Ok(IntegrationPassed(image.clone()))
    }
}

#[cgp_impl(new StageImage)]
#[use_type(HasErrorType.Error = io::Error)]
impl<Input: HasImage + HasDestination> Handler<Release, Input> {
    type Output = Candidate;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        input: Input,
        #[implicit] tools: &Tools,
    ) -> io::Result<Candidate> {
        let destination = input.destination().clone();
        let reference = format!("{}:candidate-{}", destination.repository, destination.tag);
        tools.run("stage", &[&input.image().0, &reference]).await?;
        Ok(Candidate {
            reference,
            destination,
        })
    }
}

#[cgp_impl(new ReadRegistryDigest)]
#[use_type(HasErrorType.Error = io::Error)]
impl Handler<Release, Candidate> {
    type Output = StagedImage;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        candidate: Candidate,
        #[implicit] tools: &Tools,
    ) -> io::Result<StagedImage> {
        let digest = Digest(tools.run("digest", &[&candidate.reference]).await?);
        Ok(StagedImage {
            digest,
            destination: candidate.destination,
        })
    }
}

type Evidence = Product![SmokePassed, IntegrationPassed, StagedImage];

// The only handler that knows the order and meaning of the joined results.
#[cgp_impl(new ApproveImage)]
#[use_type(HasErrorType.Error = io::Error)]
impl Handler<Release, Evidence> {
    type Output = ApprovedImage;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        evidence: Evidence,
    ) -> io::Result<ApprovedImage> {
        let product![smoke, integration, staged] = evidence;
        if smoke.0 != staged.digest || integration.0 != staged.digest {
            return Err(io::Error::other("tested and staged image digests differ"));
        }
        Ok(ApprovedImage(staged))
    }
}

impl StagedImage {
    fn reference(&self) -> String {
        format!("{}@{}", self.destination.repository, self.digest.0)
    }
}

#[cgp_impl(new SignImage)]
#[use_type(HasErrorType.Error = io::Error)]
impl Handler<Release, ApprovedImage> {
    type Output = SignedImage;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        ApprovedImage(image): ApprovedImage,
        #[implicit] tools: &Tools,
    ) -> io::Result<SignedImage> {
        tools.run("sign", &[&image.reference()]).await?;
        Ok(SignedImage(image))
    }
}

#[cgp_impl(new PublishImage)]
#[use_type(HasErrorType.Error = io::Error)]
impl Handler<Release, SignedImage> {
    type Output = String;
    async fn handle(
        &self,
        _: PhantomData<Release>,
        SignedImage(image): SignedImage,
        #[implicit] tools: &Tools,
    ) -> io::Result<String> {
        let reference = image.reference();
        tools
            .run("publish", &[&reference, &image.destination.tag])
            .await?;
        Ok(reference)
    }
}

fn main() -> io::Result<()> {
    let app = App {
        tools: Tools::new()?,
    };
    let destination = Destination {
        repository: "127.0.0.1:5017/demo/greet".into(),
        tag: app.tools.run_id(),
    };
    println!("Release tag {}:{}", destination.repository, destination.tag);
    let releases =
        stream::once(destination).then(|request| app.handle(PhantomData::<Release>, request));
    let image = futures_lite::future::block_on(pin!(releases).next()).expect("one release")?;
    println!("Verified {image}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use futures_lite::future::block_on;

    use super::*;

    fn destination() -> Destination {
        Destination {
            repository: "unused".into(),
            tag: "preview".into(),
        }
    }

    #[test]
    fn approval_requires_both_test_digests_to_match_the_registry() {
        let app = ErrorOnly::<io::Error>::default();
        for (smoke, integration, expected) in [
            ("a", "a", true),
            ("b", "a", false),
            ("a", "b", false),
            ("b", "b", false),
        ] {
            let evidence = product![
                SmokePassed(Digest(smoke.into())),
                IntegrationPassed(Digest(integration.into())),
                StagedImage {
                    digest: Digest("a".into()),
                    destination: destination()
                }
            ];
            let approvals = stream::once(evidence)
                .then(|evidence| ApproveImage::handle(&app, PhantomData::<Release>, evidence));
            let result = block_on(pin!(approvals).next()).expect("one approval");
            assert_eq!(result.is_ok(), expected);
        }
    }

    #[test]
    #[ignore = "requires Docker Buildx with the containerd image store and jq"]
    fn preview_runs_the_same_tests_without_a_destination() -> io::Result<()> {
        #[derive(Clone, CgpRecord)]
        struct Preview {
            image: Digest,
        }

        let app = App {
            tools: Tools::new()?,
        };
        let code = PhantomData::<Release>;
        block_on(async {
            let images = stream::once(destination())
                .then(|request| BuildReleaseImage::handle(&app, code, request));
            let built = pin!(images).next().await.expect("one build")?;
            let preview = Preview {
                image: built.image.clone(),
            };
            type Checks = ParallelHandlers<Product![SmokeTest, IntegrationTest]>;
            let product![smoke, integration] = Checks::handle(&app, code, preview).await?;
            assert!(smoke.0 == built.image && integration.0 == built.image);
            Ok(())
        })
    }
}
