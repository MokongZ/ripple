package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Node;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathFactory;
import javax.xml.xpath.XPathNodes;

class ArchitectureTest {
    private static final Map<String, Set<String>> ALLOWED = Map.ofEntries(
            Map.entry("api", Set.of()),
            Map.entry("spi", Set.of("api")),
            Map.entry("core", Set.of("spi")),
            Map.entry("client", Set.of("core")),
            Map.entry("spring", Set.of("client")),
            Map.entry("redis", Set.of()),
            Map.entry("storage-jdbc", Set.of("spi")),
            Map.entry("storage-postgresql", Set.of("storage-jdbc")),
            Map.entry("storage-mysql", Set.of("storage-jdbc")),
            Map.entry("storage-file", Set.of("storage-jdbc")),
            Map.entry("storage-tck", Set.of("core")),
            Map.entry("spring-boot-starter", Set.of("spring", "storage-postgresql")),
            Map.entry("spring-boot-starter-mysql", Set.of("spring", "storage-mysql", "redis")),
            Map.entry("console", Set.of("storage-postgresql", "storage-mysql", "storage-file")),
            Map.entry("benchmark", Set.of("core", "storage-postgresql", "storage-mysql", "storage-file")),
            Map.entry("example", Set.of("spring", "storage-file")),
            Map.entry("bom", Set.of()));

    private static boolean permitted(String module, String group, String artifact) {
        if (artifact.startsWith("ripple-") || group.equals("com.ripple")) {
            return artifact.startsWith("ripple-")
                    && ALLOWED.get(module).contains(artifact.substring("ripple-".length()));
        }
        if (Set.of("api", "spi", "core", "client", "storage-jdbc").contains(module)) {
            return false;
        }
        return !module.startsWith("storage-") || !group.startsWith("org.springframework");
    }

    private Document read(Path path) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        return factory.newDocumentBuilder().parse(path.toFile());
    }

    @Test
    void productionDependenciesFollowModuleBoundaries() throws Exception {
        Path root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("ripple-spi"))) {
            root = root.getParent();
        }
        assertNotNull(root);
        XPath query = XPathFactory.newInstance().newXPath();
        Set<String> seen = new HashSet<>();
        for (Node entry : query.evaluateExpression("/project/modules/module",
                read(root.resolve("pom.xml")), XPathNodes.class)) {
            String directory = entry.getTextContent().trim();
            String module = directory.replaceFirst("^ripple-", "");
            assertTrue(ALLOWED.containsKey(module), directory);
            seen.add(module);
            Document pom = read(root.resolve(directory).resolve("pom.xml"));
            String dependencies = "(/project|/project/profiles/profile)/dependencies/dependency";
            for (Node dependency : query.evaluateExpression(dependencies, pom, XPathNodes.class)) {
                if ("test".equals(query.evaluate("normalize-space(scope)", dependency))) {
                    continue;
                }
                String group = query.evaluate("normalize-space(groupId)", dependency);
                String artifact = query.evaluate("normalize-space(artifactId)", dependency);
                assertTrue(permitted(module, group, artifact), directory + " -> " + group + ":" + artifact);
            }
        }
        assertEquals(ALLOWED.keySet(), seen);
    }

    @Test
    void rejectsReverseDependenciesAndCrossPluginImports() {
        assertFalse(permitted("core", "org.springframework", "spring-context"));
        assertFalse(permitted("storage-jdbc", "com.ripple", "ripple-core"));
        assertFalse(permitted("storage-file", "com.ripple", "ripple-storage-mysql"));
        assertTrue(permitted("storage-file", "com.ripple", "ripple-storage-jdbc"));
    }
}
