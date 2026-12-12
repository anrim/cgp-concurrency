extern crate cgp_core as cgp;

use core::num::NonZeroUsize;
use std::path::Path;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::future::block_on;

#[derive(HasField)]
struct App {
    map_limit: NonZeroUsize,
}

delegate_components! { App { AsyncExecutorComponent: InlineExecution } }

impl HasErrorType for App {
    type Error = &'static str;
}

#[derive(Debug, PartialEq, Eq)]
struct Source(&'static str);

#[cgp_impl(new IsMarkdown)]
impl Handler<(), &Source> for App {
    type Output = bool;

    async fn handle(&self, _: PhantomData<()>, source: &Source) -> Result<bool, &'static str> {
        let extension = Path::new(source.0).extension().ok_or("missing extension")?;
        Ok(extension == "md")
    }
}

#[derive(Debug)]
struct Groups<T> {
    matches: Vec<T>,
    others: Vec<T>,
    failures: Vec<(usize, &'static str)>,
}

#[cgp_impl(new Classify<P>)]
impl<P, T> Handler<(), T> for App
where
    for<'a> P: Handler<App, (), &'a T, Output = bool>,
{
    type Output = (T, bool);
    async fn handle(&self, tag: PhantomData<()>, item: T) -> Result<Self::Output, &'static str> {
        let matches = P::handle(self, tag, &item).await?;
        Ok((item, matches))
    }
}

async fn partition<P, T>(app: &App, items: impl stream::Stream<Item = T>) -> Groups<T>
where
    for<'a> P: Handler<App, (), &'a T, Output = bool>,
{
    let decisions = CollectMap::<Classify<P>>::compute_async(app, PhantomData::<()>, items).await;
    let (mut matches, mut others, mut failures) = (0, 0, 0);
    for decision in &decisions {
        match decision {
            Ok((_, true)) => matches += 1,
            Ok((_, false)) => others += 1,
            Err(_) => failures += 1,
        }
    }
    let mut groups = Groups {
        matches: Vec::with_capacity(matches),
        others: Vec::with_capacity(others),
        failures: Vec::with_capacity(failures),
    };
    for (index, decision) in decisions.into_iter().enumerate() {
        match decision {
            Ok((item, true)) => groups.matches.push(item),
            Ok((item, false)) => groups.others.push(item),
            Err(error) => groups.failures.push((index, error)),
        }
    }
    groups
}

fn main() {
    let app = App {
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    let sources = [
        Source("intro.md"),
        Source("logo.svg"),
        Source("unknown"),
        Source("guide.md"),
        Source("style.css"),
    ];
    let groups = block_on(partition::<IsMarkdown, _>(&app, stream::iter(sources)));
    assert_eq!(groups.matches, [Source("intro.md"), Source("guide.md")]);
    assert_eq!(groups.others, [Source("logo.svg"), Source("style.css")]);
    assert_eq!(groups.failures, [(2, "missing extension")]);
    println!("{groups:?}");
}

#[cfg(test)]
mod tests;
