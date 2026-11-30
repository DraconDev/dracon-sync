# Fleet sync and storage tasklist

## v0.114.0 release and post-release trim

- [x] Publish v0.114.0 to crates.io and GitHub. The full workspace gates and packaged-install fixture passed. The downloaded crate matched the qualified archive, and the daemon loaded the verified release binary on 2026-11-29.
- [x] Trim Writer and Platform after release. The publication proof removed 151 Writer spools and five Platform spools, totaling 5.18 GiB of measured source allocation. The measured fleet inventory fell from 21.90 GiB to 16.85 GiB of spool data during the trim window.
- [ ] Recheck the remaining Writer spools. Writer still held 13.25 GiB, and the bounded cleanup pass deferred 134 spools. Tiles retained 0.61 GiB after its preview found no spools with publication proof.

## Publication

- [x] Give short pushes a path past a long-running hook when host memory allows. Verified `.dracon` publishing while the browser hook was running.
- [x] Show configured GitHub owners in distinct colors and use 2 GiB for the size review and automatic transfer to `dracon-uk`.
- [x] Restore the two TabMon browser test suites in the publication sandbox. The suites passed in the live gate and GitHub received the fix.
- [ ] Verify the fleet reaches zero outstanding work after producers settle. Track publication admission, hook execution, and memory holds when a repo stays active for several minutes.
  - A live check matched GitHub `main` to local `HEAD` for writer, browser, platform, and `.dracon`. A subsequent inventory showed 38 clean, three active, and no pending items, warnings, concerns, or inspection failures. Continue checking for sustained queues and freezes.
  - Loaded the tested cleanup build after the live push units cleared and verified the running executable's SHA-256. The first post-reload inventory showed 37 clean, four active, and zero pending items, warnings, concerns, or inspection failures.
  - The platform lock sweeper later removed an index lock while an epoch still owned it. The epoch deferred the commit and retained the changes. The follow-up patch puts a kernel advisory lock on daemon-owned index locks and requires the sweeper to recheck the file after `fuser`. Focused tests cover a missed owner and a lock replaced during the scan.
  - The Platform fix passed the serial workspace suite, strict workspace Clippy, the release build, and dependency policy checks. The daemon loaded the verified artifact at 23:08 after the active push units cleared.
  - GitHub advertised the six-commit browser publication at 23:13. The follow-up dashboard showed 38 clean, three active, and zero pending items, warnings, concerns, or inspection failures. Writer and Platform had no commits ahead. Browser was processing two commits created after the verified publication.

## Local storage

- [x] Compact writer, browser, and Hellhunter while preserving branch tips. Keep the private recovery archives.
- [x] Move background spool maintenance off the commit path. The latest targeted sweep removed 54 writer, 232 platform, and 114 browser spools after proving their data was already published.
  - The follow-up writer sweep removed 10 more spools using the already-published proof. It preserved 287, including 260 whose producer endpoints could not be proved published. All eight source indexes from the recovery experiment still matched their snapshots after the sweep.
  - The daemon journal later recorded removal of all eight sampled writer spools at 18:47 after proving publication. They accounted for 273.8 MiB of allocated source blocks. The private compressed archives and verified Git recovery store remain available.
  - Retired the old Python script's delete mode. Its read-only inventory remains available for historical comparisons. The current publication proof previews through `dracon-sync repair spools --repo PATH`.
- [ ] Qualify one writer spool for recovery and measure disk usage before and after, including recovery-store growth. Writer remains the largest source of aged spool bytes. Follow the [durable recovery requirements](epoch-spool-durable-recovery-2026-10-31.md).
  - Stopped the full-closure trial after it had written 3.6 GiB for a 35 MiB source spool. The original directory and index hash were verified after the attempt.
  - A scratch repository using hardlinked private archive objects and a 19.8 MiB supplemental pack reconstructed the sampled index tree and verified both producer endpoints, including 988,623 required objects. Its exact metadata copy took 34.8 MiB. The first sample therefore adds about 20 MiB even if its source could be removed. Measure incremental cost across multiple spools before qualifying deletion.
  - A further eight fenced writer spools occupied 273.8 MiB. All eight indexes and the endpoint closure were restored in a repository with no live Git object dependency. Compressed records took 53.7 MiB and the batch supplement took 25.3 MiB. The estimate is 194.8 MiB in savings against the already prepared baseline, or roughly 175 MiB after charging the first supplemental pack to the batch. This excludes scratch copies and is a recovery experiment. The original spools remain.
  - The isolated batch store passed strict Git object and connectivity checks. Its checksummed receipt binds the eight compressed archives to their reconstructed index trees. Private refs also retain 96 objects named by the original packs.
  - Restored all eight index trees from the compressed archives after the daemon removed the originals. The standalone recovery store passed strict Git integrity checks again. The roughly 175 MiB estimate includes retained recovery storage and excludes temporary validation copies.
  - A fresh read-only inventory found 1,978 spools totaling 18.69 GiB across the 41 inspected repos. Writer alone held 13.93 GiB, including 6.82 GiB in 213 spools that passed the preliminary ownership check. Those candidates still require the full recovery proof.
  - The four fault-injection mutations each failed their intended assertions on the 45b814b2 recovery source. After restoring that source, all 100 spool tests passed, including the host fixtures. Live mixed-spool qualification still needs a bounded recovery with measured storage cost.
- [ ] Repeat the fleet health check after recovery. Preserve spools whose ownership or contents cannot be proved.

## Git LFS

- [x] Audit all 41 repository tips and recent asset intake. `ai-auto-video` is the first candidate for existing large media. The scratch conversion verified 11 pointers and their restored hashes across 519.5 MiB of media.
- [x] Make Git LFS available on the daemon's existing PATH. Local tests produced canonical pointers and restored original bytes for generated writer EPUBs and covers and for browser design evidence PNGs.
- [x] Publish the 11 reviewed Video files through the existing GitHub LFS endpoint. Commit `8418931b` reached GitHub main through the existing hooks after adding the exact hash/path pairs to the repository's local LFS review list. All 11 committed pointers restored from an empty cache and matched the approved SHA-256 digests.
  - Separately verified all seven LFS objects already on video’s published `main` by fetching into an empty cache and comparing each payload with its pointer SHA-256.
  - Prepared a fast-forward candidate from the audited published tip. Its diff contains the exact 11 pointer replacements and their path-specific attributes. All 11 cached payloads matched their reviewed size and SHA-256.
  - Refreshed the candidate after video `main` advanced. The same 11 paths, Git blobs, and payload hashes verified against the new parent.
- [x] Prepare a forward-only LFS pilot for writer's generated book EPUBs and covers. The seven-day audit found about 2.1 GiB of ordinary EPUB and JPEG blob churn.
  - The broad rules match 4,481 paths and 4.03 GiB of distinct blobs at the audited published tip. A scratch pilot narrowed this to one EPUB and one cover, 698,371 bytes total, with exact paths and SHA-256 hashes recorded for review.
  - Prepared a local fast-forward commit from the observed GitHub tip. Both pilot paths still held the reviewed Git blobs.
- [x] Prepare a forward-only browser design-evidence PNG pilot after writer. The seven-day audit found about 733 MiB of ordinary PNG blob churn, with Adblock Pro design evidence the most frequently changed group.
  - The first scoped rule matches 38 paths and 8.69 MiB at the audited published tip. A scratch pilot verified one 104,833-byte PNG and recorded its exact path and hash.
  - The published screenshot changed after the first pilot. The refreshed local candidate converts the same path, and Git LFS restored all 71,749 bytes of the new published blob exactly.

## Writer storage rollout, 2026-11-30

- [x] Reclaim the verified Writer spools. The bounded pass removed all 68 from the preview plus 20 that qualified during the apply. The 88 directories occupied 3.02 GiB. The pass preserved 319 that failed proof and deferred 1,448.
- [x] Publish the two-file LFS pilot through the Writer daemon. GitHub main advertised commit `6325f7a6238`, which contains pilot commit `14208ea5f61`. Both committed pointers restored into an empty GitHub LFS cache and matched the live checkout's bytes and the reviewed SHA-256 digests. The pilot covers the 152,780-byte EPUB and 545,591-byte cover for *Doing Less on Purpose*.
- [ ] Review enrollment of future generated EPUBs and covers after the pilot. At the measured tracking tip, 5,267 paths in scope referred to 5.05 GiB of distinct raw blobs. Use this inventory to budget LFS storage and validate the generator and fresh checkouts before widening the two pilot rules.
- [ ] Prepare a separate historical cutover. Writer's published main history occupies about 10.8 GiB in the existing Git representation, including 7.4 GiB of EPUB and JPEG blobs. Record current forge refs and verified LFS objects, restore a private history archive independently, then build and measure a lightweight checkout away from the nearly full live disk. Record the old-to-new ref mapping and rollback before selecting a cutover. See the [historical migration procedure](historical-storage-migration-2026-11-17.md#proposed-separate-archival-and-cutover-operation).

## Git object storage trials, 2026-11-30

- [x] Test a compact Video checkout using the same tree as commit `8418931b`. Git's object store measured 0.96 GiB in the test checkout and 4.16 GiB in the live checkout. The test restored all 15 captured Git refs from a 2.94 GiB bundle and verified 18 LFS objects totaling 1.06 GiB in a fresh archive cache. The bundle and cache are local; independent archive custody and release validation remain prerequisites for a cutover.
- [x] Extend the Writer LFS pilot to the paper-cutting, rug-making, and rug-hooking mystery series. The six scoped rules cover existing and future EPUBs and covers for those series. GitHub main advertised `aea296f0b49`, which contains the policy commit `e324d0e063c`. All 29 published pointers restored from an empty LFS cache and matched the checked payload digests. This tranche totaled 43.14 MiB.
