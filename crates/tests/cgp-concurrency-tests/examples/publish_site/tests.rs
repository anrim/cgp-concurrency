use core::cell::Cell;
use core::pin::pin;

use async_channel::bounded;
use cgp_concurrency_tests::try_finish;

use super::*;

#[test]
fn the_preview_matches_the_documented_report() {
    let output: String = preview()
        .into_iter()
        .map(|report| report.unwrap().to_string())
        .collect();
    assert!(
        include_str!("README.md").contains(&format!("```text\n{output}```")),
        "The guide and the example disagree. Actual preview:\n{output}"
    );
}

#[test]
fn one_article_history_is_one_request_for_each_source_form() {
    use cgp_concurrency::stream;
    use futures_util::StreamExt;

    let history = || {
        [Revision {
            source: "guide@1",
            review: Review::Approved,
            format: Format::PlainText,
            title: "Guide",
            body: core::future::ready(Ok(String::from("body"))),
        }]
    };
    let expected = block_on(PublishArticle::handle(
        &SITE,
        PhantomData::<Publish>,
        stream::iter(history()),
    ))
    .unwrap()
    .unwrap();
    let singleton = live::articles(&SITE, stream::once(stream::iter(history())));
    assert_eq!(block_on(pin!(singleton).next()).unwrap().unwrap(), expected);

    let finite = live::articles(&SITE, stream::iter([stream::iter(history())]));
    let (sender, source) = bounded(1);
    let mut open = pin!(live::articles(&SITE, source));
    sender.try_send(stream::iter(history())).unwrap();
    assert_eq!(block_on(pin!(finite).next()).unwrap().unwrap(), expected);
    assert_eq!(block_on(open.next()).unwrap().unwrap(), expected);
    drop(sender);
    assert_eq!(block_on(open.next()), None);
}

#[test]
fn live_guides_show_a_page_and_an_issue_while_the_first_body_is_pending() {
    use futures_util::StreamExt;

    let (release, gate) = bounded(1);
    let started = Cell::new(false);
    let [guides, _] = sample_sections(|source, body| {
        let (gate, started) = (&gate, &started);
        async move {
            match source {
                "start@1" => {
                    started.set(true);
                    gate.recv().await.unwrap();
                }
                "tips@1" | "start@2" => panic!("rendered a draft"),
                _ => {}
            }
            Ok(body.to_owned())
        }
    });
    let [start, draft, faq, help]: [_; 4] = guides.articles.try_into().ok().unwrap();
    let (feed, histories) = bounded(2);
    let mut entries = pin!(live::articles(&SITE, histories.map(stream::iter)));
    let mut next = || try_finish(pin!(entries.next()));

    feed.try_send(start).unwrap();
    feed.try_send(draft).unwrap();
    next().expect_err("the draft should leave the preview waiting for a page or issue");
    assert!(started.get());

    feed.try_send(help).unwrap();
    assert_eq!(
        next()
            .ok()
            .expect("Help should be visible on the open feed"),
        Some(Ok(Page {
            source: "help@1",
            text: "Help\nContact support.".into()
        }))
    );
    feed.try_send(faq).unwrap();
    assert_eq!(
        next()
            .ok()
            .expect("the issue should be visible on the open feed"),
        Some(Err(Issue {
            source: "faq@2",
            reason: "missing title"
        }))
    );

    drop(feed);
    let wake = next().expect_err("the preview must drain Start after the feed closes");
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    assert_eq!(
        next().ok().expect("Start should now be visible"),
        Some(Ok(Page {
            source: "start@1",
            text: "# Start\n\nInstall the tools.".into()
        }))
    );
    assert_eq!(next().ok().expect("the feed is drained"), None);
}

#[test]
fn the_first_match_or_review_error_leaves_older_revisions_unread() {
    let issue = |reason| {
        Err(Issue {
            source: "guide@2",
            reason,
        })
    };
    let page = Ok(Some(Page {
        source: "guide@2",
        text: "# Latest\n\nbody".into(),
    }));
    for (review, title, body, expected) in [
        (
            Review::Unavailable,
            "Latest",
            None,
            issue("review unavailable"),
        ),
        (Review::Approved, "  ", None, issue("missing title")),
        (
            Review::Approved,
            "Latest",
            Some(Err("offline")),
            issue("offline"),
        ),
        (Review::Approved, "Latest", Some(Ok("body")), page),
    ] {
        let revision = |source, review, title| Revision {
            source,
            review,
            title,
            format: Format::Markdown,
            body: async move {
                body.expect("a rejected revision reached the renderer")
                    .map(str::to_owned)
            },
        };
        let mut history = stream::iter([
            revision("guide@2", review, title),
            revision("guide@1", Review::Approved, "Older"),
        ]);
        let result = block_on(PublishArticle::handle(
            &SITE,
            PhantomData::<Publish>,
            &mut history,
        ));
        assert_eq!(result, expected);
        assert_eq!(block_on(history.next()).unwrap().source, "guide@1");
    }
}

#[test]
fn a_section_with_only_drafts_keeps_its_name_and_empty_report() {
    let draft = Revision {
        source: "guide@1",
        review: Review::Draft,
        title: "Preview",
        format: Format::PlainText,
        body: async { panic!("a draft reached the renderer") },
    };
    let section = Section {
        name: "Guides",
        articles: stream::once(stream::once(draft)),
    };

    let report = block_on(PublishSection::handle(
        &SITE,
        PhantomData::<Publish>,
        section,
    ))
    .unwrap();
    assert_eq!(report.section, "Guides");
    assert_eq!(report.published, 0);
    assert!(report.text.is_empty());
}

#[test]
fn cancelling_during_rendering_releases_the_accepted_body() {
    let (supply, body) = bounded(1);
    let started = Cell::new(false);
    {
        let started = &started;
        let revision = Revision {
            source: "guide@1",
            review: Review::Approved,
            title: "Guide",
            format: Format::Markdown,
            body: async move {
                started.set(true);
                body.recv().await.unwrap()
            },
        };
        let call = pin!(PublishArticle::handle(
            &SITE,
            PhantomData::<Publish>,
            stream::once(revision)
        ));
        try_finish(call).expect_err("rendering finished without a body");
        assert!(started.get());
        assert!(!supply.is_closed());
    }
    assert!(supply.is_closed());
}

#[test]
fn each_section_gets_three_slots_and_a_late_failure_keeps_its_place() {
    let started = [const { Cell::new(0) }; 3];
    let (release, gate) = bounded::<()>(1);
    let (finish_first, first) = bounded::<()>(1);
    let sections = ["A", "B", "C"]
        .into_iter()
        .enumerate()
        .map(|(index, name)| {
            let count = &started[index];
            let articles = ["one", "two", "three", "four"].map(|source| {
                let (gate, first) = (&gate, &first);
                [Revision {
                    source,
                    review: Review::Approved,
                    format: Format::PlainText,
                    title: name,
                    body: async move {
                        count.set(count.get() + 1);
                        let _ = gate.recv().await;
                        if (name, source) == ("A", "one") {
                            let _ = first.recv().await;
                            return Err("body unavailable");
                        }
                        Ok(String::from("body"))
                    },
                }]
            });
            Section { name, articles }
        });
    let (send, requests) = bounded(1);
    let mut sites = pin!(site_reports(requests));
    let mut run = pin!(sites.next());
    let waiting = try_finish(run.as_mut()).unwrap_err();
    waiting.assert_triggered_by(|| {
        assert!(
            send.try_send(stream::iter(sections).map(section_input))
                .is_ok()
        )
    });
    let wake = try_finish(run.as_mut()).unwrap_err();
    assert_eq!(started.each_ref().map(Cell::get), [3, 3, 0]);

    // B must free a section slot for C while A still waits on its first article.
    wake.assert_triggered_by(|| assert!(release.close()));
    let wake = try_finish(run.as_mut()).unwrap_err();
    assert_eq!(started.each_ref().map(Cell::get), [4, 4, 4]);

    wake.assert_triggered_by(|| assert!(finish_first.close()));
    let reports = try_finish(run)
        .unwrap_or_else(|_| panic!("publishing stalled after both gates opened"))
        .expect("the site report is delivered while the source is open")
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        reports.iter().map(|r| r.section).collect::<Vec<_>>(),
        ["A", "B", "C"]
    );
    // The first article failed last. Its source stays first and later pages still count.
    drop(send);
    assert!(block_on(sites.next()).is_none());
    assert_eq!(reports[0].published, 3);
    assert_eq!(
        reports[0].text,
        concat!(
            "one — body unavailable\n",
            "two\nA\nbody\n",
            "three\nA\nbody\n",
            "four\nA\nbody\n",
        )
    );
}
