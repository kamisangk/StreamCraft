package com.streamcraft.service.web;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import org.springframework.core.io.ClassPathResource;

final class StudioScripts {
    private static final Pattern SCRIPT = Pattern.compile(" src=\"/js/(studio-[a-z-]+\\.js)\"");

    private StudioScripts() {
    }

    static String load() throws IOException {
        var scripts = SCRIPT.matcher(resource("templates/studio.html"));
        var source = new StringBuilder();
        while (scripts.find()) {
            source.append(resource("static/js/" + scripts.group(1))).append('\n');
        }
        return source.toString();
    }

    private static String resource(String path) throws IOException {
        return new ClassPathResource(path).getContentAsString(StandardCharsets.UTF_8);
    }
}
