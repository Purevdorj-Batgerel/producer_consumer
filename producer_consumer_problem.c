#include <conio.h>
#include <string.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>
#include <time.h>
#include <stdio.h>
#include <stdlib.h>

#define BUFFER_SIZE 5
#define SLEEP_TIME 10
#define SLEEP_TIME1 200

typedef int buffer_item;

int iMax = 0;
int iMin = 0;
int count = 0;

void *producer(void *);
void *consumer(void *);
int insert_item(buffer_item item);
int remove_item();
int convert(char a[]);

sem_t mutex;
sem_t empty;
sem_t full;

buffer_item buffer[BUFFER_SIZE];

struct thread_arg {
   int thread_num;
};

volatile int shutdown_flag = 0;

int main(int argc, char *argv[]){
	int st = convert(argv[1]);
 	int p = convert(argv[2]);
 	int c = convert(argv[3]);
 	printf("%d %d %d \n",st,p,c);

	int i;
	pthread_t con[c];
	pthread_t pro[p];

	struct thread_arg *num_p[p];
	struct thread_arg *num_c[c];

	for(i = 0; i < p; i++){
		num_p[i] = malloc(sizeof(struct thread_arg));
		num_p[i]->thread_num = i + 1;
	}
	for(i = 0; i < c; i++){
		num_c[i] = malloc(sizeof(struct thread_arg));
		num_c[i]->thread_num = i + 1;
	}

	srand(time(NULL));

	if(sem_init(&mutex, 0, 1) != 0) {
		perror("mutex init failed");
		return 1;
	}
	if(sem_init(&empty, 0, BUFFER_SIZE) != 0) {
		perror("empty sem init failed");
		return 1;
	}
	if(sem_init(&full, 0, 0) != 0) {
		perror("full sem init failed");
		return 1;
	}

	for(i = 0; i < p; i++){
		if(pthread_create(&pro[i], NULL, producer, num_p[i]) != 0) {
			perror("producer thread creation failed");
			return 1;
		}
	}
	for(i = 0; i < c; i++){
		if(pthread_create(&con[i], NULL, consumer, num_c[i]) != 0) {
			perror("consumer thread creation failed");
			return 1;
		}
	}

	sleep(st);

	shutdown_flag = 1;

	for(i = 0; i < p; i++){
		pthread_join(pro[i], NULL);
		free(num_p[i]);
	}
	for(i = 0; i < c; i++){
		pthread_join(con[i], NULL);
		free(num_c[i]);
	}

	sem_destroy(&mutex);
	sem_destroy(&empty);
	sem_destroy(&full);
	return 0;
}

void *producer(void *param) {
	struct thread_arg *no = param;
	buffer_item randA;
	while (!shutdown_flag) {
		printf("producer[%d] pause \n", no->thread_num);
		sleep(SLEEP_TIME / 1000);
		printf("producer[%d] waiting for empty slot \n", no->thread_num);
		sem_wait(&empty);
		printf("producer[%d] acquiring mutex \n", no->thread_num);
		sem_wait(&mutex);
		printf("producer[%d] ready \n", no->thread_num);
		randA = rand() % 99 + 1;
		printf("producer[%d]: ", no->thread_num);
		if (insert_item(randA) < 0)
			printf("buffer operation failed\n");
		sem_post(&mutex);
		sem_post(&full);
		printf("producer[%d] finish \n", no->thread_num);
	}
	pthread_exit(NULL);
}
void *consumer(void *param) {
	struct thread_arg *no = param;
	while (!shutdown_flag) {
		printf("consumer[%d] pause \n", no->thread_num);
		sleep(SLEEP_TIME / 1000);
		printf("consumer[%d] waiting for item \n", no->thread_num);
		sem_wait(&full);
		printf("consumer[%d] acquiring mutex \n", no->thread_num);
		sem_wait(&mutex);
		printf("consumer[%d] ready \n", no->thread_num);
		printf("consumer[%d]: ", no->thread_num);
		if (remove_item() < 0)
			printf("buffer operation failed\n");

		sem_post(&mutex);
		sem_post(&empty);
		printf("consumer[%d] finish \n", no->thread_num);
	}
	pthread_exit(NULL);
}

int insert_item(buffer_item item) {
	if(count < BUFFER_SIZE) {
		printf("produced %d\n", item);
		usleep(SLEEP_TIME1 * 1000);
		buffer[iMax] = item;
		count++;
		iMax++;
		if(iMax == BUFFER_SIZE) {
			iMax = 0;
		}
		return 0;
	} else {
		return -1;
	}
}
int remove_item() {
	if(count > 0) {
		printf("consumed %d\n", buffer[iMin]);
		usleep(SLEEP_TIME1 * 1000);
		buffer[iMin] = 0;
		count--;
		iMin++;
		if(iMin == BUFFER_SIZE) {
			iMin = 0;
		}
		return 0;
	} else {
		return -1;
	}
}
int convert(char a[]){
	int i;
	int ans = 0;
	int size = strlen(a);
	for(i=0; i<size;i++){
		ans = ans*10 + ((int)a[i]-(int)'0');
	}
	return ans;
}


/* gcc producer_consumer_problem.c -lpthread
   Usage: ./a.out <runtime_seconds> <num_producers> <num_consumers>
   Example: ./a.out 10 2 3 */
