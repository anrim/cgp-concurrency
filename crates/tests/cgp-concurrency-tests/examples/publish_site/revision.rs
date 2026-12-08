//! Application rules for approval, validation and rendering.

use cgp::prelude::*;
use cgp_handler::{Computer, ComputerComponent, Handler, HandlerComponent};

use super::{BodyResult, Format, Issue, Page, Publish, Review, Revision, Site};

#[cgp_impl(new Approved)]
impl<Body> Handler<Publish, &Revision<Body>> for Site {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: &Revision<Body>,
    ) -> Result<bool, Issue> {
        match revision.review {
            Review::Draft => Ok(false),
            Review::Approved => Ok(true),
            Review::Unavailable => Err(Issue {
                source: revision.source,
                reason: "review unavailable",
            }),
        }
    }
}

#[cgp_impl(new HasTitle)]
impl<Body> Handler<Publish, &Revision<Body>> for Site {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: &Revision<Body>,
    ) -> Result<bool, Issue> {
        Ok(!revision.title.trim().is_empty())
    }
}

pub(super) struct MissingTitle(&'static str);

#[cgp_impl(new RejectUntitled)]
impl<Body> Computer<Publish, Revision<Body>> for Site {
    type Output = MissingTitle;

    fn compute(&self, _: PhantomData<Publish>, revision: Revision<Body>) -> MissingTitle {
        MissingTitle(revision.source)
    }
}

impl CanRaiseError<MissingTitle> for Site {
    fn raise_error(MissingTitle(source): MissingTitle) -> Issue {
        Issue {
            source,
            reason: "missing title",
        }
    }
}

#[cgp_impl(new IsMarkdown)]
impl<Body> Handler<Publish, &Revision<Body>> for Site {
    type Output = bool;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: &Revision<Body>,
    ) -> Result<bool, Issue> {
        Ok(matches!(revision.format, Format::Markdown))
    }
}

impl<Body: Future<Output = BodyResult>> Revision<Body> {
    async fn render(self, format: fn(&str, &str) -> String) -> Result<Page, Issue> {
        let source = self.source;
        let body = self.body.await.map_err(|reason| Issue { source, reason })?;
        Ok(Page {
            source,
            text: format(self.title, &body),
        })
    }
}

#[cgp_impl(new Markdown)]
impl<Body: Future<Output = BodyResult>> Handler<Publish, Revision<Body>> for Site {
    type Output = Page;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: Revision<Body>,
    ) -> Result<Page, Issue> {
        revision
            .render(|title, body| format!("# {title}\n\n{body}"))
            .await
    }
}

#[cgp_impl(new PlainText)]
impl<Body: Future<Output = BodyResult>> Handler<Publish, Revision<Body>> for Site {
    type Output = Page;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        revision: Revision<Body>,
    ) -> Result<Page, Issue> {
        revision
            .render(|title, body| format!("{title}\n{body}"))
            .await
    }
}
