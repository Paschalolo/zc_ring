

/* I would like to say a more refined version of the queue in whihc the archietcture has been rethought */

#define DEFUALT_SOURCE
#include <sys/mman.h>
#include <linux/fcntl.h>
#include <atomic> 
#include <cstdint> 
#include <cstdlib>
#include <cstdio>
#include <pthread.h>
#include <new>

constexpr size_t HD_INFRENCE2 = std::hardware_destructive_interference_size * 2 ;
/* struct defintions */ 
struct __attribute__((aligned(HD_INFRENCE2))) mpmc_queue{
	alignas(HD_INFRENCE2) std::atomic<uint64_t> m_producer_idx ;
	std::atomic<uint64_t> m_consumer_idx; 
	alignas(HD_INFRENCE2) std::atomic<uint64_t> m_consumer_commit_idx; 
};
struct zc_ring {};


int main(){

	return 0 ;
}
