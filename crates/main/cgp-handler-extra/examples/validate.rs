extern crate cgp_core as cgp;

use core::pin::pin;

use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::Validate;
use cgp_handler_extra::stream::{self, Stream};
use futures_lite::StreamExt;
use futures_lite::future::block_on;

struct Publish;
struct Site {
    byte_limit: Option<usize>,
}

#[derive(Debug, PartialEq, Eq)]
struct Article {
    id: u64,
    body: String,
}

#[derive(Debug, PartialEq, Eq)]
struct TooLarge {
    article: Article,
}

#[derive(Debug, PartialEq, Eq)]
enum PublishError {
    MissingLimit,
    Rejected(TooLarge),
}

impl HasErrorType for Site {
    type Error = PublishError;
}

impl CanRaiseError<TooLarge> for Site {
    fn raise_error(error: TooLarge) -> PublishError {
        PublishError::Rejected(error)
    }
}

#[cgp_impl(new Fits)]
impl Handler<Publish, &Article> for Site {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        article: &Article,
    ) -> Result<bool, PublishError> {
        let limit = self.byte_limit.ok_or(PublishError::MissingLimit)?;
        Ok(article.body.len() <= limit)
    }
}

#[cgp_impl(new KeepRejectedArticle)]
impl Computer<Publish, Article> for Site {
    type Output = TooLarge;

    fn compute(&self, _: PhantomData<Publish>, article: Article) -> TooLarge {
        TooLarge { article }
    }
}

fn check(
    site: &Site,
    articles: impl Stream<Item = Article>,
) -> impl Stream<Item = Result<Article, PublishError>> {
    type CheckSize = Validate<PromoteRef<Fits>, KeepRejectedArticle>;
    articles.then(move |article| CheckSize::handle(site, PhantomData::<Publish>, article))
}

fn main() {
    let article = Article {
        id: 7,
        body: "Report".into(),
    };
    let small = Site {
        byte_limit: Some(5),
    };
    let larger = Site {
        byte_limit: Some(6),
    };
    let unconfigured = Site { byte_limit: None };

    block_on(async {
        let rejected = check(&small, stream::once(article));
        let Some(Err(PublishError::Rejected(TooLarge { article }))) = pin!(rejected).next().await
        else {
            panic!("expected the article back");
        };

        // Retry the same owned article with a larger limit.
        let retry = check(&larger, stream::once(article));
        let accepted = pin!(retry).next().await.expect("one retry").unwrap();
        assert_eq!(accepted.id, 7);
        assert_eq!(accepted.body, "Report");
        println!("Accepted article {} on retry", accepted.id);

        let missing = check(&unconfigured, stream::once(accepted));
        assert_eq!(
            pin!(missing).next().await,
            Some(Err(PublishError::MissingLimit))
        );
    });
}
