# Changelog

## [0.15.2](https://github.com/modell-aachen/flow/compare/v0.15.1...v0.15.2) (2026-12-22)


### Features

* **handoff:** queue only the reactors an append concerns (ENA-671) ([#91](https://github.com/modell-aachen/flow/issues/91)) ([0554196](https://github.com/modell-aachen/flow/commit/055419612617814f4a7f8a8c954d47fb35d7d0fc))

## [0.15.1](https://github.com/modell-aachen/flow/compare/v0.15.0...v0.15.1) (2026-12-14)


### Features

* **application:** report the first position reactors have not handled ([#88](https://github.com/modell-aachen/flow/issues/88)) ([4b61917](https://github.com/modell-aachen/flow/commit/4b619178a1d801a05a435826270fd76d095c07c5))
* **event_reducer:** fold after a position and report a reducer's last position ([#86](https://github.com/modell-aachen/flow/issues/86)) ([ce1d92c](https://github.com/modell-aachen/flow/commit/ce1d92ca10c547e1b1805194fb9499a62742d889))

## [0.15.0](https://github.com/modell-aachen/flow/compare/v0.14.0...v0.15.0) (2026-12-11)


### ⚠ BREAKING CHANGES

* Flow no longer pulls in Jason. An application that does not depend on Jason itself sets config :postgrex, :json_library, JSON for the Postgres store.

### Features

* configure the JSON library Flow round-trips through ([#82](https://github.com/modell-aachen/flow/issues/82)) ([54c5051](https://github.com/modell-aachen/flow/commit/54c50518909284db31cb1a98aad53ff3141d56d7))
* drop Jason as a runtime dependency ([#85](https://github.com/modell-aachen/flow/issues/85)) ([e559d0b](https://github.com/modell-aachen/flow/commit/e559d0b5df50f436f2ed484b3b06c0e7af91bd42))

## [0.14.0](https://github.com/modell-aachen/flow/compare/v0.13.0...v0.14.0) (2026-12-11)


### ⚠ BREAKING CHANGES

* **store:** the in-memory store returns event data and metadata with string keys and JSON values, as the Postgres store does.
* **store:** carry a context in the in-memory store ([#79](https://github.com/modell-aachen/flow/issues/79))

### Features

* **store:** carry a context in the in-memory store ([#79](https://github.com/modell-aachen/flow/issues/79)) ([308d034](https://github.com/modell-aachen/flow/commit/308d034a1a8a1e664836941126ace597241a8b5a))
* **store:** dump an in-memory store as a JSON-safe key ([#76](https://github.com/modell-aachen/flow/issues/76)) ([7eed911](https://github.com/modell-aachen/flow/commit/7eed9118e282849cb5f78e720becb63551d7ce0c))
* **store:** hand back in-memory data the way jsonb does ([#80](https://github.com/modell-aachen/flow/issues/80)) ([0f7fa0c](https://github.com/modell-aachen/flow/commit/0f7fa0c8e20e359479af91b3a54a2cd4c3107520))
* **test:** give each test its own in-memory store ([#81](https://github.com/modell-aachen/flow/issues/81)) ([e7d4a45](https://github.com/modell-aachen/flow/commit/e7d4a45aea62dfee641b58333cf4c252a50d0773))

## [0.13.0](https://github.com/modell-aachen/flow/compare/v0.12.5...v0.13.0) (2026-12-10)


### ⚠ BREAKING CHANGES

* the Store.Backend consume callback is consume/3, taking when_busy: as an option instead of a StoredEventReactor field; a StoredEventReactor handler takes one SequencedRecord and returns {:ok, result} | {:error, failure}; consume returns status: :raised instead of letting a handler's raise escape; ConsumeResult.duration_ms is removed.

### Features

* commit each consumed event with its checkpoint ([#72](https://github.com/modell-aachen/flow/issues/72)) ([a2b3410](https://github.com/modell-aachen/flow/commit/a2b341068d16c5da3e0f4fc3cb24f60214fdcc9e))


### Bug Fixes

* report events committed before a raising reactor to after_reactor_run ([0a47d98](https://github.com/modell-aachen/flow/commit/0a47d98b7d43089337eb967bb6029eba1c401b93))


### Refactors

* share the consume step between stores ([#74](https://github.com/modell-aachen/flow/issues/74)) ([2d06b9d](https://github.com/modell-aachen/flow/commit/2d06b9db46389f57ba8955e99865045d7f677460))


### Dependencies

* bump ecto_sql from 3.14.0 to 3.15.0 in the hex group ([#71](https://github.com/modell-aachen/flow/issues/71)) ([e5e7c13](https://github.com/modell-aachen/flow/commit/e5e7c13a9045213e7b07eff8834782f4389411ab))

## [0.12.5](https://github.com/modell-aachen/flow/compare/v0.12.4...v0.12.5) (2026-12-07)


### Documentation

* add examples guide ([f24db87](https://github.com/modell-aachen/flow/commit/f24db877cd49f58f0bc052ee140c0592b1557308))
* describe each example in its own section ([62050b7](https://github.com/modell-aachen/flow/commit/62050b7c77d0a0ad013f99a630bb9b3dcccf0add))
* pass an application to query and dispatch ([b04a8a9](https://github.com/modell-aachen/flow/commit/b04a8a96a9df627376283512bd8b765f8c0decff))
* walk through the main concepts in the introduction ([609d405](https://github.com/modell-aachen/flow/commit/609d405d334a0010b13f9807482083a8b442df40))

## [0.12.4](https://github.com/modell-aachen/flow/compare/v0.12.3...v0.12.4) (2026-11-27)


### Bug Fixes

* clear sobelow 0.19 DOS.ModuleConcat findings ([#68](https://github.com/modell-aachen/flow/issues/68)) ([3d60118](https://github.com/modell-aachen/flow/commit/3d6011856e7ff624ae35b519b87883683b496d7b))


### Dependencies

* bump the hex group across 1 directory with 4 updates ([#67](https://github.com/modell-aachen/flow/issues/67)) ([dd9b7e1](https://github.com/modell-aachen/flow/commit/dd9b7e148122ea2f1df446a6cce36680b19a5c23))

## [0.12.3](https://github.com/modell-aachen/flow/compare/v0.12.2...v0.12.3) (2026-11-25)


### Bug Fixes

* read any number of filters from the Postgres store ([#65](https://github.com/modell-aachen/flow/issues/65)) ([43305b5](https://github.com/modell-aachen/flow/commit/43305b5eb8f57f740263ca00c1fef2869c197dbf))

## [0.12.2](https://github.com/modell-aachen/flow/compare/v0.12.1...v0.12.2) (2026-11-02)


### Features

* pass reactor results to Gwt then ([#62](https://github.com/modell-aachen/flow/issues/62)) ([efcecb3](https://github.com/modell-aachen/flow/commit/efcecb3a237f01c13bb461e684829aa5a31a7782))


### Dependencies

* bump mix_test_interactive from 5.2.0 to 6.0.0 in the hex group ([#60](https://github.com/modell-aachen/flow/issues/60)) ([768a663](https://github.com/modell-aachen/flow/commit/768a663bfbcab3675955b05f423f55ed75c4f437))

## [0.12.1](https://github.com/modell-aachen/flow/compare/v0.12.0...v0.12.1) (2026-10-28)


### Dependencies

* bump the hex group with 2 updates ([#53](https://github.com/modell-aachen/flow/issues/53)) ([9c733bf](https://github.com/modell-aachen/flow/commit/9c733bfee19c628242ff68c29c5d3be103fe0324))

## [0.12.0](https://github.com/modell-aachen/flow/compare/v0.11.2...v0.12.0) (2026-10-28)


### ⚠ BREAKING CHANGES

* pass envelope and position to after-run hook ([#57](https://github.com/modell-aachen/flow/issues/57))

### Features

* pass envelope and position to after-run hook ([#57](https://github.com/modell-aachen/flow/issues/57)) ([30f4092](https://github.com/modell-aachen/flow/commit/30f40926c587d052f7eb7d95c55388bbb9e780d0))

## [0.11.2](https://github.com/modell-aachen/flow/compare/v0.11.1...v0.11.2) (2026-10-28)


### Features

* reactor handler results and after-run hook ([#54](https://github.com/modell-aachen/flow/issues/54)) ([deabb8d](https://github.com/modell-aachen/flow/commit/deabb8d6477d62826aef169853d6aa5eff2a56f5))


### Bug Fixes

* drop after-commit tracking for the run hook ([#56](https://github.com/modell-aachen/flow/issues/56)) ([2968c7a](https://github.com/modell-aachen/flow/commit/2968c7a431ac027bd13ecac0403fceff64913517))

## [0.11.1](https://github.com/modell-aachen/flow/compare/v0.11.0...v0.11.1) (2026-10-02)


### Features

* handle each event under its own context ([2f12a4c](https://github.com/modell-aachen/flow/commit/2f12a4c3fe3a2d3bb9c4e76e3e703e782887f34d))
* handle each event under its own context ([96118da](https://github.com/modell-aachen/flow/commit/96118daf85d6710fa65e91465bb94d35a256ec49))

## [0.11.0](https://github.com/modell-aachen/flow/compare/v0.10.2...v0.11.0) (2026-10-01)


### ⚠ BREAKING CHANGES

* Store.Backend.init_checkpoints/2 returns the names of the checkpoints it created instead of :ok.

### Features

* bootstrap a store's new reactors ([#49](https://github.com/modell-aachen/flow/issues/49)) ([951d3b2](https://github.com/modell-aachen/flow/commit/951d3b283e8d48b332f909bc887ecee25862b704))

## [0.10.2](https://github.com/modell-aachen/flow/compare/v0.10.1...v0.10.2) (2026-09-24)


### Dependencies

* bump ex_doc from 0.40.3 to 0.40.4 in the hex group ([#47](https://github.com/modell-aachen/flow/issues/47)) ([2a3bbb0](https://github.com/modell-aachen/flow/commit/2a3bbb083f9911baa92720370a3a3af93d80827b))

## [0.10.1](https://github.com/modell-aachen/flow/compare/v0.10.0...v0.10.1) (2026-08-19)


### Dependencies

* bump the hex group with 2 updates ([#42](https://github.com/modell-aachen/flow/issues/42)) ([eaaabc5](https://github.com/modell-aachen/flow/commit/eaaabc53ecbf47a6224a6202a1920bd5a7ed7cf3))

## [0.10.0](https://github.com/modell-aachen/flow/compare/v0.9.0...v0.10.0) (2026-08-11)


### ⚠ BREAKING CHANGES

* Schema version 3 drops the ariadne_* views version 2 created and renames the physical tables modac_flow_store, modac_flow_store_tags and modac_flow_store_reactor_checkpoints to ariadne_*, together with their sequence, indexes and constraints.
* Filter.new/1 raises ArgumentError on an empty tag list, on a tag list with repeats, and on tags that are not a list.

### Features

* rename the store tables to ariadne_* ([#40](https://github.com/modell-aachen/flow/issues/40)) ([189ad2b](https://github.com/modell-aachen/flow/commit/189ad2bef0373dc4a38a3353885c8950c83f3a98))


### Bug Fixes

* reject tag constraints that cannot constrain ([#39](https://github.com/modell-aachen/flow/issues/39)) ([a93e2c8](https://github.com/modell-aachen/flow/commit/a93e2c8b1e509882c2e302852bc510e92dfb77dc))

## [0.9.0](https://github.com/modell-aachen/flow/compare/v0.8.0...v0.9.0) (2026-08-11)


### ⚠ BREAKING CHANGES

* read the store through ariadne_* views ([#38](https://github.com/modell-aachen/flow/issues/38))

### Features

* read the store through ariadne_* views ([#38](https://github.com/modell-aachen/flow/issues/38)) ([326a804](https://github.com/modell-aachen/flow/commit/326a804e9dcf9359477bd9ca2455c381b2a048e0))


### Bug Fixes

* run InMemory reactor handlers outside the agent ([#36](https://github.com/modell-aachen/flow/issues/36)) ([7af4fd2](https://github.com/modell-aachen/flow/commit/7af4fd28dfda3f0f58d44640d7104976a992f554))

## [0.8.0](https://github.com/modell-aachen/flow/compare/v0.7.0...v0.8.0) (2026-08-10)


### ⚠ BREAKING CHANGES

* rename misleading public names ([#35](https://github.com/modell-aachen/flow/issues/35))
* raise ArgumentError on bad construction ([#33](https://github.com/modell-aachen/flow/issues/33))

### Features

* rename misleading public names ([#35](https://github.com/modell-aachen/flow/issues/35)) ([16201bc](https://github.com/modell-aachen/flow/commit/16201bcb0e542beea3ae2f6dbf5451f1697d7482))


### Refactors

* raise ArgumentError on bad construction ([#33](https://github.com/modell-aachen/flow/issues/33)) ([c2bbec6](https://github.com/modell-aachen/flow/commit/c2bbec6eb6c7bb7ca077375a1f1e71e10040de5d))

## [0.7.0](https://github.com/modell-aachen/flow/compare/v0.6.0...v0.7.0) (2026-08-07)


### ⚠ BREAKING CHANGES

* `Store.Postgres.Migration.run/1` is replaced by `up/1` and `down/1`, which take a keyword list instead of a positional prefix. Rewrite the existing store migration in place:
* split dev tooling into dev/ ([#31](https://github.com/modell-aachen/flow/issues/31))
* rename the OTP app to :ariadne_flow ([#29](https://github.com/modell-aachen/flow/issues/29))
* the event envelope is a struct ([#27](https://github.com/modell-aachen/flow/issues/27))

### Features

* rename the OTP app to :ariadne_flow ([#29](https://github.com/modell-aachen/flow/issues/29)) ([95d4e32](https://github.com/modell-aachen/flow/commit/95d4e32e0fa2ecb1ca785f4ded343135b26284f7))
* split dev tooling into dev/ ([#31](https://github.com/modell-aachen/flow/issues/31)) ([622e249](https://github.com/modell-aachen/flow/commit/622e2491db27999ac36abd24dc23b2bf18481b67))
* the event envelope is a struct ([#27](https://github.com/modell-aachen/flow/issues/27)) ([8e329b7](https://github.com/modell-aachen/flow/commit/8e329b756a6ea4139fa8ce8f1371750dafeb924c))
* versioned store migrations ([#32](https://github.com/modell-aachen/flow/issues/32)) ([d4bed65](https://github.com/modell-aachen/flow/commit/d4bed65e06aca0776131f8a19a128f379677c2b3))


### Bug Fixes

* scope credo to dev/test, add Hex metadata ([#30](https://github.com/modell-aachen/flow/issues/30)) ([0b929f5](https://github.com/modell-aachen/flow/commit/0b929f52da1dffbe48727448e3fbf228a3027772))

## [0.6.0](https://github.com/modell-aachen/flow/compare/v0.5.1...v0.6.0) (2026-08-07)


### ⚠ BREAKING CHANGES

* engines schedule, Flow executes ([#25](https://github.com/modell-aachen/flow/issues/25))

### Features

* engines schedule, Flow executes ([#25](https://github.com/modell-aachen/flow/issues/25)) ([62d4868](https://github.com/modell-aachen/flow/commit/62d4868cefe8c903efdaa3a8f419e6decaf9656b))

## [0.5.1](https://github.com/modell-aachen/flow/compare/v0.5.0...v0.5.1) (2026-08-05)


### Features

* declare the type an event is stored under ([#22](https://github.com/modell-aachen/flow/issues/22)) ([8a04fcd](https://github.com/modell-aachen/flow/commit/8a04fcd63eba3ff5d13e81a8796998215b91b313))
* retry a dispatch on append conflict ([#24](https://github.com/modell-aachen/flow/issues/24)) ([5e92c86](https://github.com/modell-aachen/flow/commit/5e92c86ac0c406771f3766f7b91967c21ab25d06))

## [0.5.0](https://github.com/modell-aachen/flow/compare/v0.4.0...v0.5.0) (2026-08-05)


### ⚠ BREAKING CHANGES

* `Reactor.start_after_position` defaults to `:head` instead of `0` and accepts either, so `%Reactor{start_after_position: 0}` no longer matches a default-constructed reactor and `Reactor.new/2` raises on any other value. A checkpoint-less reactor carrying an integer declaration now has it honoured on its first run, where a dispatch previously overrode it: such a reactor works through the whole matching history on that run, inside the dispatch's transaction under the default inline engine. Run `Application.catch_up/2` at deploy or boot to keep that off a request. A reactor that already has a checkpoint is unaffected. `ReactorRun.new/1` raises on a `:head` declaration rather than defaulting to a position, so a caller building a run by hand must resolve it; the documented engine contract (`execute/2`, `sync?/1`, `inline?/1`, `dump/1`, `load/1`) is untouched.

### Features

* drive reactors out of band with catch_up ([#20](https://github.com/modell-aachen/flow/issues/20)) ([c738a83](https://github.com/modell-aachen/flow/commit/c738a83fd69632097e9c9bee956ebd535e1e44a6))

## [0.4.0](https://github.com/modell-aachen/flow/compare/v0.3.0...v0.4.0) (2026-08-04)


### ⚠ BREAKING CHANGES

* await sync reactors after the commit ([#19](https://github.com/modell-aachen/flow/issues/19))
* continue the reaction pass after a failure ([#18](https://github.com/modell-aachen/flow/issues/18))
* make the dispatch error contract explicit ([#15](https://github.com/modell-aachen/flow/issues/15))
* remove the AfterCommit mechanism ([#16](https://github.com/modell-aachen/flow/issues/16))

### Features

* await sync reactors after the commit ([#19](https://github.com/modell-aachen/flow/issues/19)) ([036eea1](https://github.com/modell-aachen/flow/commit/036eea1d5fd039f1e7ac8f5a75d5cfba58f68417))
* continue the reaction pass after a failure ([#18](https://github.com/modell-aachen/flow/issues/18)) ([5e3caaf](https://github.com/modell-aachen/flow/commit/5e3caafa63c37ece44440877aa6ef182210c91e9))
* make the dispatch error contract explicit ([#15](https://github.com/modell-aachen/flow/issues/15)) ([27ac497](https://github.com/modell-aachen/flow/commit/27ac497a059a5fad6fdfa3ae685affe53903ed34))
* remove the AfterCommit mechanism ([#16](https://github.com/modell-aachen/flow/issues/16)) ([4e0c786](https://github.com/modell-aachen/flow/commit/4e0c7864faf380aa52cd7e49262d0c5b0357f33c))


### Refactors

* dispatch collaborators as structs ([e405273](https://github.com/modell-aachen/flow/commit/e40527327af26b605353a082e32d3526d80c8899))
* rename Reactions to Handoff ([b3a8545](https://github.com/modell-aachen/flow/commit/b3a85454f8afffcc25e15abefcad442a31693487))


### Documentation

* remove comments from Consistency ([3fec48e](https://github.com/modell-aachen/flow/commit/3fec48ee01e1e8b58bd5036ca17d0d86224ed9fd))

## [0.3.0](https://github.com/modell-aachen/flow/compare/v0.2.0...v0.3.0) (2026-07-31)


### ⚠ BREAKING CHANGES

* add only_last_event to query items ([#11](https://github.com/modell-aachen/flow/issues/11))
* Store.Backend gained a count/1 callback, so a backend outside this repo has to implement it. Store.Postgres.total_events/1 is gone — call Store.count/1 instead.

### Features

* add count to the store backend contract ([7723cc8](https://github.com/modell-aachen/flow/commit/7723cc8312ba0a5d53a675e565520eaca16a7e50))
* add only_last_event to query items ([#11](https://github.com/modell-aachen/flow/issues/11)) ([07edbb5](https://github.com/modell-aachen/flow/commit/07edbb53b4024f2e64fb674dd4116873bdaf2ad6))
* define the store backend behaviour ([#7](https://github.com/modell-aachen/flow/issues/7)) ([525058a](https://github.com/modell-aachen/flow/commit/525058aa3e7bfabe81d5133c32e6d724740177f3))


### Refactors

* make the normalised query a struct ([#13](https://github.com/modell-aachen/flow/issues/13)) ([9877bde](https://github.com/modell-aachen/flow/commit/9877bde34a66bd083899f99a230d3bd876a94ea6))
* merge Postgres.Query into the backend ([f11647d](https://github.com/modell-aachen/flow/commit/f11647dfd59ad74f7c08df2e821b9649d8f483bb))
* normalise a query once per dispatch ([#12](https://github.com/modell-aachen/flow/issues/12)) ([8b3a9f3](https://github.com/modell-aachen/flow/commit/8b3a9f3aa860ba737165bf5a3253c19ea25e8340))
* normalise the query in Store.consume ([#14](https://github.com/modell-aachen/flow/issues/14)) ([bdb13fe](https://github.com/modell-aachen/flow/commit/bdb13feda1de863b2bc4ec5d152c7fde658721bc))


### Documentation

* drop moduledocs until 1.0 ([2dcaa41](https://github.com/modell-aachen/flow/commit/2dcaa41f4158d24c6db08c27ddbfd1617c0bf3fd))
* scope the dump portability claim per backend ([9f01782](https://github.com/modell-aachen/flow/commit/9f017824de527fdbd033651d42e499fc06108001))


### Dependencies

* bump postgrex from 0.22.2 to 0.22.3 in the hex group ([#10](https://github.com/modell-aachen/flow/issues/10)) ([c643445](https://github.com/modell-aachen/flow/commit/c64344570fba246c75265329649ff33693ebfb18))

## [0.2.0](https://github.com/modell-aachen/flow/compare/v0.1.0...v0.2.0) (2026-07-31)


### ⚠ BREAKING CHANGES

* Store.read/3 returns %{events: [...]} without :append_condition, and EventReducer.evaluate/2 returns the reduced result instead of {result, append_condition}. Callers that read and then append conditionally build the condition with AppendCondition.for_read/2.

### Refactors

* build append conditions only for writes ([#5](https://github.com/modell-aachen/flow/issues/5)) ([29f696a](https://github.com/modell-aachen/flow/commit/29f696a16683e2689fc4379352596d228776e3ea))
