package com.ripple;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPath;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

class ArchitectureTest {
    private static final Map<String, Set<String>> ALLOWED = allowed();
    private static final Set<String> PURE_MODULES =
            new HashSet<>(Arrays.asList("api", "spi", "core", "client", "storage-jdbc"));

    private static Map<String, Set<String>> allowed() {
        Map<String, Set<String>> map = new HashMap<>();
        map.put("api", Collections.emptySet());
        map.put("spi", set("api"));
        map.put("core", set("spi"));
        map.put("client", set("core"));
        map.put("spring", set("client"));
        map.put("redis", Collections.emptySet());
        map.put("storage-jdbc", set("spi"));
        map.put("storage-postgresql", set("storage-jdbc"));
        map.put("storage-mysql", set("storage-jdbc"));
        map.put("storage-file", set("storage-jdbc"));
        map.put("storage-tck", set("core"));
        map.put("spring-boot-starter", set("spring", "storage-postgresql"));
        map.put("spring-boot-starter-mysql", set("spring", "storage-mysql", "redis"));
        map.put("console", set("storage-postgresql", "storage-mysql", "storage-file"));
        map.put("benchmark", set("core", "storage-postgresql", "storage-mysql", "storage-file"));
        map.put("example", set("spring", "storage-file"));
        map.put("bom", Collections.emptySet());
        return Collections.unmodifiableMap(map);
    }

    private static Set<String> set(String... values) {
        return Collections.unmodifiableSet(new HashSet<>(Arrays.asList(values)));
    }

    private static boolean permitted(String module, String group, String artifact) {
        if (artifact.startsWith("ripple-") || group.equals("com.ripple")) {
            return artifact.startsWith("ripple-")
                    && ALLOWED.get(module).contains(artifact.substring("ripple-".length()));
        }
        if (PURE_MODULES.contains(module)) {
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
        Path root = Paths.get("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("ripple-spi"))) {
            root = root.getParent();
        }
        assertNotNull(root);
        XPath query = XPathFactory.newInstance().newXPath();
        Set<String> seen = new HashSet<>();
        NodeList modules = (NodeList) query.evaluate(
                "/project/modules/module", read(root.resolve("pom.xml")), XPathConstants.NODESET);
        for (int i = 0; i < modules.getLength(); i++) {
            Node entry = modules.item(i);
            String directory = entry.getTextContent().trim();
            String module = directory.replaceFirst("^ripple-", "");
            assertTrue(ALLOWED.containsKey(module), directory);
            seen.add(module);
            Document pom = read(root.resolve(directory).resolve("pom.xml"));
            String dependencies = "(/project|/project/profiles/profile)/dependencies/dependency";
            NodeList deps = (NodeList) query.evaluate(dependencies, pom, XPathConstants.NODESET);
            for (int j = 0; j < deps.getLength(); j++) {
                Node dependency = deps.item(j);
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
