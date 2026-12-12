package starstorm.batch.eval

/** Every experiment [[EvalRunner]] runs, one per probabilistic structure (ERD §6.5: "one experiment file per
  * structure by its owner"). To add yours: write `<Name>Experiment.scala` in this folder (see [[Experiment]])
  * and add it to [[All]] in the same pull request.
  *
  * {{{
  *   structure        owner   ticket
  *   hll              Ahmed   STA-15
  *   cms_top10        Ahmed   STA-16
  *   cms_star_farm    Remaa   STA-19
  *   bloom            Omar    STA-22
  *   lsh              Reem    STA-13   not in All: LshExperiment.main runs it on its own (it needs the
  *                                     files under data/eval/lsh/ and about 8 GB; see LshExperiment)
  * }}}
  */
object Experiments {

  val All: Seq[Experiment] = Seq(
    HllExperiment,
    CmsTop10Experiment,
    StarFarmExperiment,
    BloomExperiment
    // lsh: not here; LshExperiment.Registered, run with LshExperiment.main
  )
}
