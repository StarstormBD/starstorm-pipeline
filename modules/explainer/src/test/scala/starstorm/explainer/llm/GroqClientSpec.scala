package starstorm.explainer.llm

import java.time.Duration

import io.circe.Json
import io.circe.parser.parse
import sttp.client3._
import sttp.client3.testing.SttpBackendStub
import sttp.model.{Header, StatusCode}

import starstorm.common.config.{LlmConfig, LlmProvider}
import starstorm.common.model.AlertCategory

/** The Groq client against a stubbed HTTP backend: the request it sends, and every kind of answer. */
class GroqClientSpec extends munit.FunSuite {

  private val text = RepoText("microsoft/typescript-go", Some("# TypeScript 7\nA native port of the compiler."), Some("Go port"), Seq("typescript"))

  /** A chat-completion body whose message is `content`. */
  private def completion(content: String): String =
    Json.obj("choices" -> Json.arr(Json.obj("message" -> Json.obj("role" -> Json.fromString("assistant"), "content" -> Json.fromString(content))))).noSpaces

  private def client(code: Int, body: String, headers: Header*): (GroqClient, () => Option[Request[_, _]]) = {
    var seen = Option.empty[Request[_, _]]
    val backend = SttpBackendStub.synchronous.whenAnyRequest.thenRespondF { req =>
      seen = Some(req)
      Response(body, StatusCode(code), "", headers.toList)
    }
    (new GroqClient("test-key", "some-model", backend = backend), () => seen)
  }

  test("sends the model, temperature 0, JSON mode, the key as a bearer token, and the repo's text") {
    val (groq, request) = client(200, completion("""{"category":"dev_tool","reason":"A Go port of the TypeScript compiler, 10x faster."}"""))
    assertEquals(groq.explain(text), LlmResult.Explained(Explanation(AlertCategory.DevTool, "A Go port of the TypeScript compiler, 10x faster.")))
    val req = request().get
    assertEquals(req.uri.toString, "https://api.groq.com/openai/v1/chat/completions")
    assertEquals(req.header("Authorization"), Some("Bearer test-key"))
    val body = parse(req.body.asInstanceOf[StringBody].s).toOption.get.hcursor
    assertEquals(body.downField("model").as[String], Right("some-model"))
    assertEquals(body.downField("temperature").as[Int], Right(0))
    assertEquals(body.downField("response_format").downField("type").as[String], Right("json_object"))
    val user = body.downField("messages").downN(1).downField("content").as[String].toOption.get
    assert(user.contains("Repository: microsoft/typescript-go") && user.contains("Description: Go port") && user.contains("A native port"), user)
    val system = body.downField("messages").downN(0).downField("content").as[String].toOption.get
    AlertCategory.All.foreach(c => assert(system.contains("\"" + c + "\""), c))
  }

  test("US3 scenario 5: the category must be one from the list; names and other spellings are mapped to its id") {
    assertEquals(GroqClient.normalizeCategory("MCP server or Claude skill"), Some(AlertCategory.McpServerOrSkill))
    assertEquals(GroqClient.normalizeCategory("Dev-Tool"), Some(AlertCategory.DevTool))
    assertEquals(GroqClient.normalizeCategory("ai_agent"), Some(AlertCategory.AiAgent))
    assertEquals(GroqClient.normalizeCategory("game"), None)
    val (groq, _) = client(200, completion("""{"category":"game","reason":"A game."}"""))
    assert(groq.explain(text).isInstanceOf[LlmResult.Invalid])
  }

  test("only the first sentence of the reason is kept; fenced JSON is read; an empty reason is off the list") {
    val (groq, _) = client(200, completion("```json\n{\"category\":\"Security\",\"reason\":\"  A scanner for leaked keys.  It is new. \"}\n```"))
    assertEquals(groq.explain(text), LlmResult.Explained(Explanation(AlertCategory.Security, "A scanner for leaked keys.")))
    assertEquals(GroqClient.firstSentence("Supports v1.2 of the API. Then more."), "Supports v1.2 of the API.")
    val (empty, _) = client(200, completion("""{"category":"other","reason":"  "}"""))
    assert(empty.explain(text).isInstanceOf[LlmResult.Invalid])
    val (prose, _) = client(200, completion("It is a dev tool."))
    assert(prose.explain(text).isInstanceOf[LlmResult.Invalid])
  }

  test("errors never throw: rate limit with Groq's wait, refused key, 5xx, a bad request, the network") {
    val (limited, _) = client(429, """{"error":{"message":"Rate limit reached"}}""", Header("retry-after", "7.2"))
    assertEquals(limited.explain(text), LlmResult.Unavailable("rate limit (HTTP 429)", Some(Duration.ofSeconds(8))))
    val (badJson, _) = client(400, """{"error":{"code":"json_validate_failed","failed_generation":""}}""")
    assert(badJson.explain(text).isInstanceOf[LlmResult.Invalid], "Groq could not make JSON: ask again later")
    Seq(401, 403, 500, 503, 400).foreach { code =>
      val (groq, _) = client(code, "{}")
      assert(groq.explain(text).isInstanceOf[LlmResult.Unavailable], code.toString)
    }
    val down = new GroqClient("k", "m", backend = SttpBackendStub.synchronous.whenAnyRequest.thenRespondF(_ => throw new java.net.ConnectException("refused")))
    assert(down.explain(text).isInstanceOf[LlmResult.Unavailable])
  }

  test("the README is cut to the first 4,000 characters; the key never shows in the client's name") {
    val long = text.copy(readme = Some("x" * 10000))
    assert(GroqClient.userPrompt(long).count(_ == 'x') == GroqClient.MaxReadmeChars)
    assert(!new GroqClient("secret-key", "m").toString.contains("secret"))
  }

  test("starstorm.llm picks the client: noop, or groq with a model and a key") {
    assertEquals(LlmClient.fromConfig(LlmConfig(LlmProvider.Noop, "", None)), NoopLlmClient)
    assert(LlmClient.fromConfig(LlmConfig(LlmProvider.Groq, "m", Some("k"))).isInstanceOf[GroqClient])
    intercept[IllegalArgumentException](LlmClient.fromConfig(LlmConfig(LlmProvider.Groq, "", Some("k"))))
    intercept[IllegalArgumentException](LlmClient.fromConfig(LlmConfig(LlmProvider.Groq, "m", None)))
  }
}
