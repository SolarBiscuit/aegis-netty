import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Runs aegis-netty's tests on this computer with every Java 17, 21 and 25 it finds, every Netty version in the kit, and three ways to compress.
 * Changes nothing outside the kit except aegis-deflate's native library, which goes to its usual place. Works with any Java from 8 up.
 * {@code gradlew testKit} makes the kit.
 *
 * <pre>java -cp kit RunKit [--all] [folder of a Java ...]</pre>
 *
 * With {@code --all} it is a failure when one of the three Java versions is missing.
 */
public final class RunKit {
    private static final int[] VERSIONS = {17, 21, 25};
    private static final String[][] WAYS = {
        {"native", "-Dexpected.native=true"},
        {"no Unsafe", "-Dexpected.native=true", "-Dio.netty.noUnsafe=true"},
        {"java", "-Dexpected.native=false", "-Daegis.deflate.backend=java"}};
    /** Fewer successful tests than this means that they were not found. */
    private static final int AT_LEAST = 140;
    private static final int MINUTES = 5;
    private static final boolean WINDOWS = System.getProperty("os.name").startsWith("Windows");

    private static File java(File home) {
        return new File(home, WINDOWS ? "bin\\java.exe" : "bin/java");
    }

    /** The version from the file "release" that every Java has, 0 if there is none. */
    private static int version(File home) {
        File release = new File(home, "release");
        if (!java(home).isFile() || !release.isFile()) {
            return 0;
        }
        try {
            Matcher m = Pattern.compile("JAVA_VERSION=\"(\\d+)").matcher(new String(Files.readAllBytes(release.toPath()), StandardCharsets.UTF_8));
            return m.find() ? Integer.parseInt(m.group(1)) : 0;
        } catch (IOException e) {
            return 0;
        }
    }

    /** Looks at a folder and at most {@code depth} levels below it. */
    private static void look(File folder, int depth, Map<Integer, File> found) {
        int v = version(folder);
        for (int wanted : VERSIONS) {
            if (v == wanted && !found.containsKey(v)) {
                found.put(v, folder);
            }
        }
        File[] below = depth > 0 && v == 0 ? folder.listFiles(File::isDirectory) : null;
        if (below != null) {
            Arrays.sort(below);
            for (File f : below) {
                look(f, depth - 1, found);
            }
        }
    }

    private static Map<Integer, File> javas(List<String> folders) {
        Map<Integer, File> found = new TreeMap<>();
        for (String a : folders) {
            look(new File(a), 1, found);
        }
        look(new File(System.getProperty("java.home")), 0, found);
        for (Map.Entry<String, String> e : System.getenv().entrySet()) {
            if (e.getKey().startsWith("JAVA_HOME")) {
                look(new File(e.getValue()), 0, found);
            }
        }
        look(new File(System.getProperty("user.home"), ".jdks"), 1, found);
        if (WINDOWS) {
            for (String variable : new String[] {"ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"}) {
                String base = System.getenv(variable);
                if (base != null) {
                    for (String vendor : new String[] {"Eclipse Adoptium", "Java", "Microsoft", "Zulu", "BellSoft", "Amazon Corretto", "Programs\\Eclipse Adoptium"}) {
                        look(new File(base, vendor), 1, found);
                    }
                }
            }
            // The Java that Minecraft's launchers bring along.
            look(new File(String.valueOf(System.getenv("APPDATA")), ".minecraft\\runtime"), 3, found);
            look(new File(String.valueOf(System.getenv("LOCALAPPDATA")), "Packages\\Microsoft.4297127D64EC6_8wekyb3d8bbwe\\LocalCache\\Local\\runtime"), 3, found);
        } else {
            look(new File("/usr/lib/jvm"), 1, found);
        }
        return found;
    }

    private static String jars(File folder) {
        StringBuilder sb = new StringBuilder();
        File[] files = folder.listFiles((d, n) -> n.endsWith(".jar"));
        if (files == null || files.length == 0) {
            throw new IllegalStateException("no jars in " + folder + ": is the kit complete?");
        }
        Arrays.sort(files);
        for (File f : files) {
            sb.append(f).append(File.pathSeparatorChar);
        }
        return sb.toString();
    }

    private static int count(String text, String what) {
        Matcher m = Pattern.compile("(\\d+) tests " + what).matcher(text);
        return m.find() ? Integer.parseInt(m.group(1)) : 0;
    }

    /** One JVM. Element 0 is the line to show, element 1 the whole output if something failed, otherwise null. */
    private static String[] run(File kit, File home, int java, File netty, String[] way) throws Exception {
        String version = netty.getName().substring("netty-".length());
        boolean addresses = !way[0].equals("no Unsafe") || version.startsWith("4.2") && java >= 25;
        List<String> command = new ArrayList<>(Arrays.asList(java(home).getPath(), "-Xmx1g", "-Dexpected.netty=" + version, "-Dexpected.addresses=" + addresses));
        command.addAll(Arrays.asList(way).subList(1, way.length));
        File tests = new File(kit, "tests");
        command.addAll(Arrays.asList("-cp", tests + File.pathSeparator + jars(new File(kit, "lib")) + jars(netty), "org.junit.platform.console.ConsoleLauncher", "execute",
                "--scan-classpath", tests.getPath(), "--details", "tree", "--details-theme", "ascii", "--disable-ansi-colors", "--disable-banner"));
        // Into a file, so that a JVM that hangs can be stopped and still shows how far it got.
        File log = File.createTempFile("aegis-netty-test", ".txt", kit.getParentFile());
        String text;
        int code;
        try {
            Process p = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log).start();
            p.getOutputStream().close();
            boolean ended = p.waitFor(MINUTES, TimeUnit.MINUTES);
            code = ended ? p.exitValue() : -1;
            if (!ended) {
                p.destroyForcibly().waitFor();
            }
            text = new String(Files.readAllBytes(log.toPath()), Charset.defaultCharset()) + (ended ? "" : "\nstopped after " + MINUTES + " minutes\n");
        } finally {
            if (!log.delete()) {
                log.deleteOnExit(); // Windows can still hold it for a moment
            }
        }
        boolean good = code == 0 && count(text, "successful") >= AT_LEAST && count(text, "failed") == 0;
        return new String[] {String.format("%s Java %d, Netty %-13s %-10s %d passed, %d failed", good ? "ok  " : "FAIL", java, version, way[0] + ":", count(text, "successful"), count(text, "failed")),
            good ? null : text};
    }

    public static void main(String[] args) throws Exception {
        File kit = new File(RunKit.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getAbsoluteFile();
        List<String> folders = new ArrayList<>(Arrays.asList(args));
        boolean needAll = folders.remove("--all");
        Map<Integer, File> javas = javas(folders);
        File result = new File(kit.getParentFile(), "result.txt");
        try (PrintWriter file = new PrintWriter(result, "UTF-8")) {
            List<String> head = new ArrayList<>();
            head.add("aegis-netty on " + System.getProperty("os.name") + " " + System.getProperty("os.version") + ", " + System.getProperty("os.arch") + ", "
                    + Runtime.getRuntime().availableProcessors() + " threads");
            for (int v : VERSIONS) {
                head.add("Java " + v + ": " + (javas.containsKey(v) ? javas.get(v) : "not found, not tested"));
            }
            head.add("");
            for (String l : head) {
                System.out.println(l);
                file.println(l);
            }
            if (needAll && javas.size() < VERSIONS.length) {
                System.out.println("FAIL: not every Java was found");
                System.exit(2);
            }
            if (javas.isEmpty()) {
                System.out.println("Install Java 17, or give the folder of one: run-tests.bat \"C:\\path\\to\\java\"");
                System.exit(2);
            }
            File[] nettys = kit.listFiles((d, n) -> n.startsWith("netty-"));
            Arrays.sort(nettys);
            // The tests measure times and use threads of their own, so not one JVM per processor.
            ExecutorService pool = Executors.newFixedThreadPool(Math.max(1, Math.min(6, Runtime.getRuntime().availableProcessors() / 2)));
            List<Future<String[]>> all = new ArrayList<>();
            for (Map.Entry<Integer, File> j : javas.entrySet()) {
                for (File netty : nettys) {
                    for (String[] way : WAYS) {
                        Callable<String[]> job = () -> run(kit, j.getValue(), j.getKey(), netty, way);
                        all.add(pool.submit(job));
                    }
                }
            }
            pool.shutdown();
            int bad = 0;
            StringBuilder details = new StringBuilder();
            for (Future<String[]> f : all) {
                String[] r = f.get();
                System.out.println(r[0]);
                file.println(r[0]);
                if (r[1] != null) {
                    bad++;
                    details.append("\n==== ").append(r[0]).append('\n').append(r[1]);
                }
            }
            String end = (bad == 0 ? "PASS: all " + all.size() : "FAIL: " + bad + " of " + all.size()) + (javas.size() < VERSIONS.length ? " (not every Java was found)" : "");
            System.out.println("\n" + end + "\nWritten to " + result);
            file.println("\n" + end + details);
            file.flush();
            System.exit(bad == 0 ? 0 : 1);
        }
    }
}
