<?php

ini_set("display_errors", "stderr");
require dirname(__DIR__) . "/vendor/autoload.php";

$consumer = new Spiral\RoadRunner\Jobs\Consumer();
$markerDir = getenv("RR_KAFKA_RETRY_MARKER_DIR");
if ($markerDir === false || $markerDir === "" || !is_dir($markerDir)) {
    fwrite(STDERR, "RR_KAFKA_RETRY_MARKER_DIR must be an existing directory\n");
    exit(2);
}

while ($task = $consumer->waitTask()) {
    try {
        $payload = $task->getPayload();

        if (str_starts_with($payload, "crash-once:")) {
            $marker = rtrim($markerDir, "/\\") . "/rr_kafka_retry_" . preg_replace('/[^a-zA-Z0-9._-]/', "_", $payload);
            $fp = @fopen($marker, "xb");
            if ($fp !== false) {
                fwrite($fp, "1");
                fclose($fp);
                exit(1);
            }
            if (!is_file($marker)) {
                $err = error_get_last();
                fwrite(STDERR, "failed to create retry marker: " . ($err["message"] ?? "unknown error") . "\n");
                exit(2);
            }
            $task->ack();
            continue;
        }

        if (str_starts_with($payload, "poison:")) {
            exit(1);
        }

        if (str_starts_with($payload, "nack-drop:")) {
            $task->nack("drop", false);
            continue;
        }

        $task->ack();
    } catch (\Throwable $e) {
        $task->nack((string)$e, false);
    }
}
