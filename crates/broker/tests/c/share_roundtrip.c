/* librdkafka's preview share consumer (KIP-932) against Camus (ADR 0026).
 *
 * share_roundtrip <bootstrap> <topic> <group> <want> <seconds>
 *
 * Joins share group <group>, prints the value of every record it is given,
 * one per line, with implicit acknowledgement, until <want> records arrive
 * or <seconds> pass with none, then commits and leaves. Exits 0 on a clean
 * close. */
#include <librdkafka/rdkafka.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

int main(int argc, char **argv) {
        if (argc != 6) {
                fprintf(stderr, "usage: %s bootstrap topic group want seconds\n", argv[0]);
                return 2;
        }
        char errstr[512];
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        if (rd_kafka_conf_set(conf, "bootstrap.servers", argv[1], errstr, sizeof(errstr)) ||
            rd_kafka_conf_set(conf, "group.id", argv[3], errstr, sizeof(errstr))) {
                fprintf(stderr, "config: %s\n", errstr);
                return 1;
        }
        rd_kafka_share_t *share = rd_kafka_share_consumer_new(conf, errstr, sizeof(errstr));
        if (!share) {
                fprintf(stderr, "new: %s\n", errstr);
                return 1;
        }
        rd_kafka_topic_partition_list_t *topics = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(topics, argv[2], RD_KAFKA_PARTITION_UA);
        rd_kafka_resp_err_t subscribed = rd_kafka_share_subscribe(share, topics);
        rd_kafka_topic_partition_list_destroy(topics);
        if (subscribed) {
                fprintf(stderr, "subscribe: %s\n", rd_kafka_err2str(subscribed));
                return 1;
        }
        long want = atol(argv[4]);
        long idle = atol(argv[5]);
        long got = 0;
        time_t last = time(NULL);
        while (got < want && time(NULL) - last < idle) {
                rd_kafka_messages_t *batch = NULL;
                rd_kafka_error_t *error = rd_kafka_share_poll(share, 500, &batch);
                if (error) {
                        fprintf(stderr, "poll: %s\n", rd_kafka_error_string(error));
                        rd_kafka_error_destroy(error);
                        continue;
                }
                size_t count = batch ? rd_kafka_messages_count(batch) : 0;
                for (size_t i = 0; i < count; i++) {
                        rd_kafka_message_t *message = rd_kafka_messages_get(batch, i);
                        if (message->err) {
                                fprintf(stderr, "record: %s\n", rd_kafka_err2str(message->err));
                                continue;
                        }
                        printf("%.*s\n", (int)message->len, (const char *)message->payload);
                        got++;
                        last = time(NULL);
                }
                fflush(stdout);
                rd_kafka_messages_destroy(batch);
        }
        rd_kafka_topic_partition_list_t *partitions = NULL;
        rd_kafka_error_t *committed = rd_kafka_share_commit_sync(share, 10000, &partitions);
        if (committed) {
                fprintf(stderr, "commit: %s\n", rd_kafka_error_string(committed));
                rd_kafka_error_destroy(committed);
        }
        if (partitions)
                rd_kafka_topic_partition_list_destroy(partitions);
        rd_kafka_error_t *closed = rd_kafka_share_consumer_close(share);
        if (closed) {
                fprintf(stderr, "close: %s\n", rd_kafka_error_string(closed));
                rd_kafka_error_destroy(closed);
        }
        rd_kafka_share_destroy(share);
        return 0;
}
