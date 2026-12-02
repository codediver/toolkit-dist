Spring can't do this out of the box. Property sources from the Config Server all merge into one flat `Environment`, so the later profile wins. To get a prefix per profile, fetch each profile yourself and add it back under its own prefix. An `EnvironmentPostProcessor` is the cleanest place for that, because the properties then work with `@ConfigurationProperties` and `@Value`.

```java
public class PrefixedConfigServerPostProcessor implements EnvironmentPostProcessor, Ordered {

    // profile -> prefix
    private static final Map<String, String> PROFILES = Map.of(
        "profileA", "a",
        "profileB", "b");

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment env, SpringApplication app) {
        String uri   = env.getProperty("spring.cloud.config.uri", "http://localhost:8888");
        String name  = env.getProperty("spring.cloud.config.name",
                           env.getProperty("spring.application.name"));
        String label = env.getProperty("spring.cloud.config.label", "main");
        RestTemplate rest = new RestTemplate();

        PROFILES.forEach((profile, prefix) -> {
            org.springframework.cloud.config.environment.Environment remote =
                rest.getForObject("{uri}/{name}/{profile}/{label}",
                    org.springframework.cloud.config.environment.Environment.class,
                    uri, name, profile, label);

            // Server returns highest precedence first; reverse so it wins
            var sources = new ArrayList<>(remote.getPropertySources());
            Collections.reverse(sources);

            Map<String, Object> props = new LinkedHashMap<>();
            for (var ps : sources) {
                ps.getSource().forEach((k, v) -> props.put(prefix + "." + k, v));
            }
            env.getPropertySources()
               .addLast(new MapPropertySource("configserver-" + prefix, props));
        });
    }

    @Override
    public int getOrder() {
        return ConfigDataEnvironmentPostProcessor.ORDER + 1; // after normal config loading
    }
}
```

Register it in `META-INF/spring.factories`:

```
org.springframework.boot.env.EnvironmentPostProcessor=com.example.PrefixedConfigServerPostProcessor
```

Then bind each set on its own:

```java
@ConfigurationProperties("a") public record AConfig(String url, int timeout) {}
@ConfigurationProperties("b") public record BConfig(String url, int timeout) {}
```

**Things to watch:**

- **Shared files:** each profile request also returns the shared `application.yml` / `{app}.yml`. If you only want what's in the profile file, keep only the sources whose name ends in `-{profile}.yml` (or `.properties`).
- **Turn off normal activation:** don't also put these profiles in `spring.profiles.active`, or they'll still merge flat into the main environment.
- **Security:** if your Config Server needs auth, add basic auth or a token to the `RestTemplate`.
- **Spring Boot 4:** I believe `EnvironmentPostProcessor` moved to the `org.springframework.boot` package, so check which package your version uses.

**Simpler fix if you control the config repo:** nest the keys under a root key in each file (`a:` in `app-profileA.yml`, `b:` in `app-profileB.yml`). Then they never collide and you don't need any custom code.