<?php

declare(strict_types=1);

namespace Tgi\LaravelPhpRedisSentinel\Tests\Support;

use Illuminate\Filesystem\Filesystem;
use RuntimeException;
use Symfony\Component\Process\Process;

/**
 * The application of docker/horizon, in the test container, with the package installed from the working tree.
 *
 * It has an install of its own, made once per run in the container's own file system: Laravel discovers a package from
 * Composer's list of those installed, which never names the root package, so one that borrowed this repository's
 * vendor directory would have to name the provider itself.
 *
 * Its code runs in processes of its own, since the test's process has this repository's classes loaded. Settings that
 * differ from its configuration are passed as environment variables, which Horizon hands on to its workers.
 */
final class HorizonApplication
{
    /**
     * As many as its configuration asks for.
     */
    public const int WORKERS = 2;

    private const string PATH = '/tmp/horizon-application';

    /**
     * Composer's list of what the application has installed, kept in the working tree: CI reads there which versions
     * were tested once the container is gone.
     */
    private const string INSTALLED = __DIR__.'/../../build/horizon-installed.json';

    private const string LOG = self::PATH.'/storage/logs/laravel.log';

    /**
     * The name of each job that ran, a line for each attempt, as the job writes it.
     */
    private const string RAN = self::PATH.'/storage/logs/ran';

    /**
     * The file that the jobs that wait look for.
     */
    private const string GO = self::PATH.'/storage/logs/go';

    private static bool $installed = false;

    private ?Process $horizon = null;

    /**
     * @param  array<string, string>  $environment
     */
    private function __construct(private readonly array $environment) {}

    /**
     * The application with the given environment variables and nothing logged or run, installed the first time.
     *
     * @param  array<string, string>  $environment
     *
     * @throws RuntimeException When the installation fails, with Composer's output.
     */
    public static function with(array $environment = []): self
    {
        if (! self::$installed) {
            self::install();
            self::$installed = true;
        }

        (new Filesystem)->delete([self::LOG, self::RAN, self::GO]);

        return new self($environment);
    }

    /**
     * The name of each job that ran, once for each attempt, in order.
     *
     * @return list<string>
     */
    public function ran(): array
    {
        return is_file(self::RAN) ? file(self::RAN, FILE_IGNORE_NEW_LINES) ?: [] : [];
    }

    /**
     * Let the jobs that wait go on, and those still to run not wait.
     */
    public function letTheJobsGoOn(): void
    {
        file_put_contents(self::GO, '');
    }

    /**
     * Have the jobs that wait do so again, from the next that runs.
     */
    public function holdTheJobs(): void
    {
        (new Filesystem)->delete(self::GO);
    }

    /**
     * Run PHP code in the application, booted as for a console command, and return what it returns, which must survive
     * a JSON round trip.
     *
     * @throws RuntimeException When the code fails, with its output.
     */
    public function run(string $code): mixed
    {
        $output = $this->process([PHP_BINARY, '-r', <<<PHP
            require 'vendor/autoload.php';
            (require 'bootstrap/app.php')->make(Illuminate\\Contracts\\Console\\Kernel::class)->bootstrap();
            echo json_encode((static function () { {$code} })(), JSON_THROW_ON_ERROR);
            PHP]);

        return json_decode($output, true, flags: JSON_THROW_ON_ERROR);
    }

    /**
     * Run an artisan command to its end, and return its output.
     *
     * @throws RuntimeException When the command fails, with its output.
     */
    public function artisan(string ...$arguments): string
    {
        return $this->process([PHP_BINARY, 'artisan', ...array_values($arguments)]);
    }

    /**
     * Start Horizon, and wait until its workers run.
     *
     * @throws RuntimeException When they do not within 20 seconds, with Horizon's output.
     */
    public function start(): void
    {
        $this->horizon = new Process([PHP_BINARY, 'artisan', 'horizon'], self::PATH, $this->environment, timeout: null);
        $this->horizon->start();

        try {
            Servers::waitUntil(fn (): bool => count($this->workers()) === self::WORKERS, 20, "Horizon's workers to start");
        } catch (RuntimeException $exception) {
            throw new RuntimeException("{$exception->getMessage()}\n{$this->output()}", previous: $exception);
        }
    }

    /**
     * Wait for Horizon to end by itself, every process of it, and return its exit code.
     *
     * @throws RuntimeException When it does not within the given seconds, with its output.
     */
    public function waitForTheEnd(float $seconds): int
    {
        try {
            Servers::waitUntil(fn (): bool => ! $this->horizon?->isRunning() && $this->processes() === [], $seconds, 'Horizon to end');
        } catch (RuntimeException $exception) {
            throw new RuntimeException("{$exception->getMessage()}\n{$this->output()}", previous: $exception);
        }

        return (int) $this->horizon?->getExitCode();
    }

    /**
     * Send Horizon the signal a process manager stops it with.
     */
    public function terminate(): void
    {
        $this->horizon?->signal(SIGTERM);
    }

    /**
     * Kill whatever still runs of Horizon.
     */
    public function kill(): void
    {
        Servers::waitUntil(function (): bool {
            foreach (array_keys($this->processes()) as $id) {
                posix_kill($id, SIGKILL);
            }

            return $this->processes() === [];
        }, 10, "Horizon's processes to be killed");

        $this->horizon?->stop(0);
    }

    /**
     * The process IDs of Horizon's master, its supervisor and its workers.
     *
     * @return list<int>
     */
    public function processIds(): array
    {
        return array_keys($this->processes());
    }

    /**
     * The process IDs of Horizon's workers.
     *
     * @return list<int>
     */
    public function workers(): array
    {
        return array_keys(array_filter($this->processes(), static fn (string $command): bool => str_contains($command, ' horizon:work ')));
    }

    /**
     * What the application logged, its workers included, from the given level up: each line its level and message.
     *
     * @return list<string>
     */
    public function logged(string $level = 'WARNING'): array
    {
        $levels = ['DEBUG', 'INFO', 'NOTICE', 'WARNING', 'ERROR', 'CRITICAL', 'ALERT', 'EMERGENCY'];
        $logged = [];

        foreach (is_file(self::LOG) ? file(self::LOG, FILE_IGNORE_NEW_LINES) ?: [] : [] as $line) {
            $entry = json_decode($line, true, flags: JSON_THROW_ON_ERROR);

            if (array_search($entry['level_name'], $levels, true) >= array_search($level, $levels, true)) {
                $logged[] = "{$entry['level_name']}: {$entry['message']}";
            }
        }

        return $logged;
    }

    /**
     * The command line of each process of Horizon, its master, supervisor and workers, by process ID.
     *
     * Read from /proc: Horizon's own list is in Redis, and the image has no ps.
     *
     * @return array<int, string>
     */
    private function processes(): array
    {
        $processes = [];

        foreach (glob('/proc/[0-9]*') ?: [] as $process) {
            $command = self::command($process);

            if (str_contains($command, ' artisan horizon')) {
                $processes[(int) basename($process)] = $command;
            }
        }

        return $processes;
    }

    /**
     * The command line of a process in the application's directory, given its directory in /proc; empty for any other.
     *
     * Horizon starts each process through a shell that PHP then replaces, and its command line is empty for a moment
     * in between. So an empty one is read again, or a process that runs would be missing from the list.
     */
    private static function command(string $process): string
    {
        do {
            // One that ended meanwhile cannot be read, and a defunct one has no working directory.
            if (@readlink("{$process}/cwd") !== self::PATH) {
                return '';
            }

            $command = (string) @file_get_contents("{$process}/cmdline");
        } while ($command === '');

        return str_replace("\0", ' ', $command);
    }

    /**
     * Copy the application and install it, with the package linked to the working tree.
     */
    private static function install(): void
    {
        $files = new Filesystem;
        $files->deleteDirectory(self::PATH);
        $files->copyDirectory(dirname(__DIR__, 2).'/docker/horizon', self::PATH);

        foreach (['bootstrap/cache', 'storage/framework/views', 'storage/logs'] as $directory) {
            $files->ensureDirectoryExists(self::PATH."/{$directory}");
        }

        (new self([]))->process(['composer', 'update', '--prefer-dist', '--no-interaction', '--no-progress'], 300);

        $files->ensureDirectoryExists(dirname(self::INSTALLED));
        $files->copy(self::PATH.'/vendor/composer/installed.json', self::INSTALLED);
    }

    /**
     * Run a command in the application's directory to its end, and return what it wrote.
     *
     * @param  list<string>  $command
     * @param  float  $seconds  How long it may take; one that needs Redis may have to wait for an election first.
     *
     * @throws RuntimeException When it fails, with its output.
     */
    private function process(array $command, float $seconds = 45): string
    {
        $process = new Process($command, self::PATH, $this->environment, timeout: $seconds);

        if ($process->run() !== 0) {
            throw new RuntimeException(sprintf(
                "[%s] failed with exit code %d:\n%s",
                implode(' ', array_slice($command, 0, 2)),
                $process->getExitCode(),
                trim($process->getOutput().$process->getErrorOutput()),
            ));
        }

        return $process->getOutput();
    }

    /**
     * What Horizon wrote so far, and what the application logged.
     */
    private function output(): string
    {
        return trim($this->horizon?->getOutput().$this->horizon?->getErrorOutput()."\n".implode("\n", $this->logged('DEBUG')));
    }
}
