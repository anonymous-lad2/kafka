# Debug 04 — The JSON Body That Never Arrives

**Level:** 1  
**Related note:** `../../notes/02-spring-kafka-wiring.md`

## Symptom

POSTing JSON produces a `CustomMessage` with null fields, or the request fails with 400/415. The GET endpoint may also fail because the returned `String` is treated as a view name.

## Broken code

```java
@Controller("/app")
public class MessageController {

    @GetMapping()
    public String Welcome() {
        return "Welcome! Have a great day ahead";
    }

    @PostMapping("/send")
    public void SendMessage(CustomMessage message) {
        // ...
    }
}
```

## What to inspect

1. What does `@Controller("/app")` actually set?
2. Is there a class-level `@RequestMapping`?
3. How does Spring bind a complex parameter without `@RequestBody`?
4. What does `@Controller` do with a `String` return value?
5. What HTTP status and content type does the request use?

## Questions

- Why is the endpoint at `/send` instead of `/app/send`?
- What is the difference between `@Controller` and `@RestController`?
- What does `@RequestBody` tell Spring to do?
- What happens to JSON fields if Spring treats the parameter as a model attribute?

## Hint

<details>
<summary>Reveal hint</summary>

Without `@RequestBody`, Spring does not read the JSON body into the object. It treats the parameter as a model attribute and looks at query/form parameters instead. Also, `@Controller` plus a `String` return is a view name, not a response body.

</details>

## Fix direction

<details>
<summary>Reveal fix direction</summary>

Use `@RestController` for JSON/plain responses. Put the class-level path on `@RequestMapping` (or include the full path in each mapping). Annotate the POST parameter with `@RequestBody`. Keep the HTTP method and content type consistent.

</details>

## Experiment

1. Send a request with `Content-Type: application/json` and a body.
2. Log the fields inside the handler. Are they null?
3. Try a query parameter instead of a JSON body. Does it bind? That tells you which binding path Spring used.
4. Check the response status and body after switching to `@RestController`.

## Done when

- `POST /app/send` (or your chosen path) reads the JSON body.
- `orderId` and `description` are non-null.
- The response is a normal REST response, not a missing-view error.
