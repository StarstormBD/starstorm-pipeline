package starstorm.enricher.embed

import java.nio.file.{Files, Path}

import scala.collection.JavaConverters._

import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer
import ai.djl.inference.Predictor
import ai.djl.ndarray.NDList
import ai.djl.repository.zoo.{Criteria, ZooModel}
import ai.djl.translate.{Batchifier, Translator, TranslatorContext}

/** [[Embedder]] that runs all-MiniLM-L6-v2 (ONNX) with DJL and ONNX Runtime, the same way
  * sentence-transformers does, so the future Python API gets the same vectors for the same text:
  *
  *  1. tokenize with the model's `tokenizer.json` ([CLS] ... [SEP]), cut to `maxTokens` tokens (256, the
  *     model's `max_seq_length`)
  *  1. run the model on `input_ids`, `attention_mask` (and `token_type_ids` if the model takes them)
  *  1. mean pooling: average the token vectors whose attention mask is 1
  *  1. L2 normalization: the result has length 1, so cosine similarity is a dot product
  *
  * The model and tokenizer are loaded once (see [[MiniLmEmbedder.load]]) and reused for every text.
  * `embed` is synchronized, because a DJL predictor must not be used by two threads at once.
  * `embed` rejects blank text: the caller decides what a repo with no text means (it is not searchable).
  * Call `close` to free the native model and tokenizer; `embed` fails after that.
  */
final class MiniLmEmbedder private (
    tokenizer: HuggingFaceTokenizer,
    model: ZooModel[String, Array[Double]],
    predictor: Predictor[String, Array[Double]],
    maxChars: Int
) extends Embedder {

  private var closed = false

  override def embed(text: String): Seq[Double] = synchronized {
    if (closed) throw new IllegalStateException("embedder is closed")
    Embedder.checked(predictor.predict(MiniLmEmbedder.prepare(text, maxChars)).toSeq)
  }

  override def close(): Unit = synchronized {
    if (!closed) {
      closed = true
      try predictor.close()
      finally
        try model.close()
        finally tokenizer.close()
    }
  }
}

object MiniLmEmbedder {

  /** Files expected in the model directory (from huggingface.co/sentence-transformers/all-MiniLM-L6-v2). */
  val ModelFile     = "model.onnx"
  val TokenizerFile = "tokenizer.json"

  /** sentence-transformers' `max_seq_length` for this model: longer texts are cut to this many tokens. */
  val DefaultMaxTokens = 256

  /** Texts are cut to this many characters before tokenizing, so a huge README costs little.
    * 256 tokens are far fewer characters than this, so the cut never changes the result in practice.
    */
  val DefaultMaxChars = 50000

  /** Same epsilons as sentence-transformers (mask count clamp) and torch `F.normalize`. */
  private val MaskEps = 1e-9
  private val NormEps = 1e-12

  /** Loads the tokenizer and model from `modelDir` (containing [[ModelFile]] and [[TokenizerFile]]).
    * Throws IllegalArgumentException if a file is missing.
    */
  def load(modelDir: Path, maxTokens: Int = DefaultMaxTokens, maxChars: Int = DefaultMaxChars): MiniLmEmbedder = {
    require(maxTokens > 2, "maxTokens must leave room for [CLS] and [SEP]")
    require(maxChars > 0, "maxChars must be positive")
    checkModelDir(modelDir)

    val tokenizer = HuggingFaceTokenizer
      .builder()
      .optTokenizerPath(modelDir.resolve(TokenizerFile))
      .optAddSpecialTokens(true)
      .optTruncation(true)
      .optMaxLength(maxTokens)
      .optPadding(false)
      .build()

    try {
      val criteria = Criteria
        .builder()
        .setTypes(classOf[String], classOf[Array[Double]])
        .optEngine("OnnxRuntime")
        .optModelPath(modelDir)
        .optModelName(ModelFile.stripSuffix(".onnx"))
        .optTranslator(new MiniLmTranslator(tokenizer))
        .build()
      val model = criteria.loadModel()
      try new MiniLmEmbedder(tokenizer, model, model.newPredictor(), maxChars)
      catch { case e: Throwable => model.close(); throw e }
    } catch {
      case e: Throwable => tokenizer.close(); throw e
    }
  }

  /** Fails with a clear message if `modelDir` is not a directory holding both model files. */
  def checkModelDir(modelDir: Path): Unit = {
    require(Files.isDirectory(modelDir), s"model directory not found: $modelDir")
    Seq(ModelFile, TokenizerFile).foreach { f =>
      require(Files.isRegularFile(modelDir.resolve(f)), s"missing $f in model directory $modelDir")
    }
  }

  /** The text that is tokenized: trimmed and cut to `maxChars`. Blank text is rejected. */
  def prepare(text: String, maxChars: Int = DefaultMaxChars): String = {
    require(text != null && text.trim.nonEmpty, "cannot embed blank text")
    val t = text.trim
    if (t.length <= maxChars) t else t.substring(0, maxChars)
  }

  /** Mean pooling over the tokens with mask 1, then L2 normalization, as sentence-transformers does.
    *
    * @param hidden the model output for one text, `seqLen` × `dim` numbers flattened row by row
    * @param mask   the attention mask, `seqLen` values of 0 or 1
    */
  def meanPoolNormalize(hidden: Array[Float], mask: Array[Long], dim: Int): Array[Double] = {
    val seqLen = mask.length
    require(hidden.length == seqLen * dim, s"output has ${hidden.length} numbers, expected $seqLen × $dim")
    val sum   = new Array[Double](dim)
    var count = 0.0
    var t     = 0
    while (t < seqLen) {
      if (mask(t) != 0L) {
        val m    = mask(t).toDouble
        val base = t * dim
        var d    = 0
        while (d < dim) { sum(d) += hidden(base + d) * m; d += 1 }
        count += m
      }
      t += 1
    }
    val mean = sum.map(_ / math.max(count, MaskEps))
    val norm = math.sqrt(mean.map(x => x * x).sum)
    mean.map(_ / math.max(norm, NormEps))
  }

  /** DJL translator: text -> model inputs, model output -> pooled, normalized vector.
    * Every NDArray is created by the context's manager, so DJL frees it after each prediction.
    */
  private final class MiniLmTranslator(tokenizer: HuggingFaceTokenizer) extends Translator[String, Array[Double]] {

    override def processInput(ctx: TranslatorContext, input: String): NDList = {
      val enc     = tokenizer.encode(input)
      val mask    = enc.getAttentionMask
      val manager = ctx.getNDManager
      ctx.setAttachment("mask", mask)

      val byName = Map(
        "input_ids"      -> enc.getIds,
        "attention_mask" -> mask,
        "token_type_ids" -> enc.getTypeIds
      )
      // Feed only the inputs the model declares, in its order.
      val declared = Option(ctx.getModel.describeInput()).map(_.keys().asScala.toList).getOrElse(Nil)
      val names    = if (declared.nonEmpty) declared else List("input_ids", "attention_mask", "token_type_ids")
      val arrays = names.map { name =>
        val values = byName.getOrElse(name, throw new IllegalStateException(s"unexpected model input: $name"))
        val a      = manager.create(Array(values)) // shape [1, seqLen]
        a.setName(name)
        a
      }
      new NDList(arrays: _*)
    }

    override def processOutput(ctx: TranslatorContext, list: NDList): Array[Double] = {
      val hidden = Option(list.get("last_hidden_state")).getOrElse(list.get(0)) // [1, seqLen, dim]
      val shape  = hidden.getShape
      require(shape.dimension() == 3 && shape.get(0) == 1L, s"unexpected model output shape: $shape")
      val mask = ctx.getAttachment("mask").asInstanceOf[Array[Long]]
      meanPoolNormalize(hidden.toFloatArray, mask, shape.get(2).toInt)
    }

    // One text at a time, already shaped [1, seqLen]: no batching.
    override def getBatchifier: Batchifier = null
  }
}
