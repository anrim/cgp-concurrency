extern crate cgp_core as cgp;

use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent, PromoteRef};
use cgp_handler_extra::Validate;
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

fn main() {
    type CheckSize = Validate<PromoteRef<Fits>, KeepRejectedArticle>;
    let check = |byte_limit, article| {
        block_on(CheckSize::handle(
            &Site { byte_limit },
            PhantomData::<Publish>,
            article,
        ))
    };
    let article = Article {
        id: 7,
        body: "Report".into(),
    };

    // Recover the rejected article and retry with a larger limit.
    let Err(PublishError::Rejected(TooLarge { article })) = check(Some(5), article) else {
        panic!("expected the article back");
    };
    let accepted = check(Some(6), article).unwrap();
    assert_eq!(accepted.id, 7);
    assert_eq!(accepted.body, "Report");
    println!("Accepted article {} on retry", accepted.id);

    assert_eq!(check(None, accepted), Err(PublishError::MissingLimit));
}
