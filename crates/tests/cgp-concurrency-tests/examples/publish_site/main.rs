//! Preview a site from in-memory articles. Each history is already newest first.
//! Start with `PublishSection`, then follow `PublishArticle` for one history.
extern crate cgp_core as cgp;

use core::fmt::{self, Write};
use core::num::NonZeroUsize;

use cgp::field::impls::UseField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{AsyncComputer, ComposeHandlers, PromoteRef};
use cgp_handler_extra::{BranchHandlers, Find, Fold, Validate};
use futures_lite::future::block_on;
use revision::{Approved, HasTitle, IsMarkdown, Markdown, PlainText, RejectUntitled};

mod revision;
#[cfg(test)]
mod tests;

// Every handler uses this tag, even when its input and output types change.
struct Publish;

// Each map reads its own limit from Site.
type PublishSite = Map<PublishSection, UseField<Symbol!("section_limit")>>;
type PublishArticles = FilterMap<PublishArticle, UseField<Symbol!("article_limit")>>;
type LatestApproved = Find<PromoteRef<Approved>>;
type CheckTitle = Validate<PromoteRef<HasTitle>, RejectUntitled>;
type RenderByFormat = BranchHandlers<PromoteRef<IsMarkdown>, Markdown, PlainText>;
type ValidateAndRender = ComposeHandlers<CheckTitle, RenderByFormat>;

#[derive(HasField)]
struct Site {
    section_limit: NonZeroUsize,
    article_limit: NonZeroUsize,
}

const SITE: Site = Site {
    section_limit: NonZeroUsize::new(2).unwrap(),
    article_limit: NonZeroUsize::new(3).unwrap(),
};

delegate_components! { Site { AsyncExecutorComponent: InlineExecution } }

struct Section<Articles> {
    name: &'static str,
    articles: Articles,
}

enum Review {
    Draft,
    Approved,
    Unavailable,
}

enum Format {
    Markdown,
    PlainText,
}

type BodyResult = Result<String, &'static str>;

struct Revision<Body> {
    source: &'static str,
    review: Review,
    format: Format,
    title: &'static str,
    // Only the chosen renderer polls the body future.
    body: Body,
}

#[derive(Debug, PartialEq, Eq)]
struct Page {
    source: &'static str,
    text: String,
}

#[derive(Debug, PartialEq, Eq)]
struct Issue {
    source: &'static str,
    reason: &'static str,
}

impl HasErrorType for Site {
    type Error = Issue;
}

// FilterMap removes skips. Each remaining entry is a page or an issue.
type ArticleResult = Result<Page, Issue>;

#[derive(Debug)]
struct Report {
    section: &'static str,
    published: usize,
    text: String,
}

#[cgp_impl(new PublishSection)]
impl<Articles> Handler<Publish, Section<Articles>> for Site
where
    PublishArticles: AsyncComputer<Site, Publish, Articles, Output = Vec<ArticleResult>>,
{
    type Output = Report;

    async fn handle(
        &self,
        tag: PhantomData<Publish>,
        section: Section<Articles>,
    ) -> Result<Report, Issue> {
        let results = PublishArticles::compute_async(self, tag, section.articles).await;
        let report = Report {
            section: section.name,
            published: 0,
            text: String::new(),
        };
        Fold::<AddToReport>::fold_stream(self, tag, report, cgp_concurrency::stream::iter(results))
            .await
    }
}

#[cgp_impl(new PublishArticle)]
impl<History, Body> Handler<Publish, History> for Site
where
    History: IntoIterator<Item = Revision<Body>>,
    Body: Future<Output = BodyResult>,
{
    type Output = Option<Page>;

    async fn handle(
        &self,
        tag: PhantomData<Publish>,
        revisions: History,
    ) -> Result<Option<Page>, Issue> {
        let Some(revision) =
            LatestApproved::find_stream(self, tag, cgp_concurrency::stream::iter(revisions))
                .await?
        else {
            return Ok(None);
        };
        ValidateAndRender::handle(self, tag, revision)
            .await
            .map(Some)
    }
}

#[cgp_impl(new AddToReport)]
impl Handler<Publish, (Report, ArticleResult)> for Site {
    type Output = Report;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        (mut report, entry): (Report, ArticleResult),
    ) -> Result<Report, Issue> {
        // An article error belongs in the report. Returning Err here would stop the fold.
        match entry {
            Ok(page) => {
                report.published += 1;
                writeln!(report.text, "{}\n{}", page.source, page.text).unwrap();
            }
            Err(issue) => writeln!(report.text, "{} — {}", issue.source, issue.reason).unwrap(),
        }
        Ok(report)
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{} ({} published)", self.section, self.published)?;
        f.write_str(&self.text)
    }
}

fn preview() -> Vec<Result<Report, Issue>> {
    use Format::{Markdown, PlainText};
    use Review::{Approved, Draft, Unavailable};

    let revision = |source, review, format, title, body: &'static str| Revision {
        source,
        review,
        format,
        title,
        body: async move { Ok(body.to_owned()) },
    };
    let sections = [
        Section {
            name: "Guides",
            articles: vec![
                vec![
                    revision("start@2", Draft, Markdown, "Preview", ""),
                    revision("start@1", Approved, Markdown, "Start", "Install the tools."),
                ],
                vec![revision("tips@1", Draft, PlainText, "Tips", "")],
                vec![
                    revision("faq@2", Approved, Markdown, "", ""),
                    revision("faq@1", Approved, Markdown, "FAQ", "Old answers."),
                ],
                vec![revision(
                    "help@1",
                    Approved,
                    PlainText,
                    "Help",
                    "Contact support.",
                )],
            ],
        },
        Section {
            name: "News",
            articles: vec![vec![
                revision("news@2", Unavailable, PlainText, "News", ""),
                revision("news@1", Approved, PlainText, "News", "Old news."),
            ]],
        },
    ];

    block_on(PublishSite::compute_async(
        &SITE,
        PhantomData::<Publish>,
        sections,
    ))
}

fn main() -> Result<(), Issue> {
    for result in preview() {
        let report = result?;
        print!("{report}");
    }
    Ok(())
}
