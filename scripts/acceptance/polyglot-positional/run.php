<?php

declare(strict_types=1);

require $argv[1];

use DurableWorkflow\Client;
use DurableWorkflow\Worker;
use DurableWorkflow\Worker\ActivityContext;
use DurableWorkflow\Worker\WorkflowContext;

$url = getenv('DURABLE_WORKFLOW_RUNTIME_URL');
$queue = getenv('DURABLE_WORKFLOW_TASK_QUEUE');
$worker = Worker::create(new Client($url, workerToken: getenv('DURABLE_WORKFLOW_WORKER_TOKEN')), $queue)
    ->registerActivity('positional.php-charge', static fn (ActivityContext $context, string $order, int $cents): string => "php:$order:$cents")
    ->registerActivity('positional.php-total', static fn (ActivityContext $context, array $cents): string => 'php:total:'.array_sum($cents))
    ->registerWorkflow('positional.php-workflow', static function (WorkflowContext $context): array {
        return [
            $context->activity('positional.rust-charge', ['order-42', 500]),
            $context->activity('positional.rust-total', [[12, 34]]),
        ];
    });

$pid = pcntl_fork();
if ($pid === -1) {
    throw new RuntimeException('could not start the PHP worker');
}
if ($pid === 0) {
    $worker->run(1);
    exit(0);
}

try {
    $client = new Client($url, controlToken: getenv('DURABLE_WORKFLOW_CLIENT_TOKEN'));
    foreach (['php' => 'rust', 'rust' => 'php'] as $caller => $callee) {
        $id = 'positional-'.$caller.'-'.bin2hex(random_bytes(8));
        $handle = $client->startWorkflow('positional.'.$caller.'-workflow', $id, $queue);
        $result = $handle->result(30, 0.2);
        if ($result !== ["$callee:order-42:500", "$callee:total:46"]) {
            throw new RuntimeException($caller.' observed wrong arguments: '.json_encode($result, JSON_THROW_ON_ERROR));
        }
        echo json_encode(['caller' => $caller, 'callee' => $callee, 'results' => $result], JSON_THROW_ON_ERROR), PHP_EOL;
    }
} finally {
    posix_kill($pid, SIGTERM);
    pcntl_waitpid($pid, $status);
}
