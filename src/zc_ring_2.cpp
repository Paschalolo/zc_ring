

/* I would like to say a more refined version of the queue in whihc the archietcture has been rethought */

#include <emmintrin.h>
#define DEFUALT_SOURCE
#if defined(__x86_64__)
#include <immintrin.h>
#endif 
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
	alignas(HD_INFRENCE2) std::atomic<std::uint64_t> m_producer_idx ;
	
	alignas(HD_INFRENCE2) std::atomic<uint64_t> m_consumer_idx; 
	std::atomic<std::uint64_t> m_consumer_commit_idx; 
};


struct __attribute__((aligned(HD_INFRENCE2))) overflow_mpmc_queue{
	alignas(HD_INFRENCE2) std::atomic<std::uint64_t> m_producer_idx ;
	std::atomic<std::uint64_t> m_producer_commit_idx ;
	
	alignas(HD_INFRENCE2) std::atomic<uint64_t> m_consumer_idx; 
	std::atomic<std::uint64_t> m_consumer_commit_idx; 
};

enum zc_ring_mapping : int {
	ZCRING_MAP_DEFAULT , 
	ZCRING_MAP_HUGE2MB ,
	ZCRING_MAP_HUGE1GB ,
};

template <size_t PROD > 
concept zc_ring_checks = (PROD < 64 );

template <size_t PROD /* No. of producers*/ , size_t CONS /* No. of consumers */ , int ZCRING_MAP = ZCRING_MAP_DEFAULT ,  
	 size_t QUEUE_SZ = 8192ULL >
	 requires zc_ring_checks<PROD>
struct __attribute__((aligned(HD_INFRENCE2))) zc_ring {
	/* We have currently mask count of producers up to 63 threads with extra queue for overflow 
	 * NOTE : the consumers can scale up to massive counts */
	alignas(HD_INFRENCE2) std::atomic<std::uint64_t> m_mask_available_producers_;

	alignas(HD_INFRENCE2) std::atomic<uint8_t> m_state_; /* This is the state of the system if its on or off*/
	std::atomic<std::uint32_t> m_ack_count ; /* The acknowlege ment counter */

	alignas(HD_INFRENCE2) mpmc_queue m_mpmc_queues_[PROD];
	void* m_queues_[PROD + 1ULL] ;

	zc_ring();
	~zc_ring();
	

};

struct zcring_producer{
	private :
		mpmc_queue* m_local_mpmc_que_;
		void* m_queue_;
		overflow_mpmc_queue* m_local_ovf_mpmc_que_;
		void* m_overflow_queue_;
		std::atomic<std::uint64_t>* m_local_mask_aval_produceers_ptr_;
		std::uint64_t m_local_cached_consu_idx ;
	public : 
		zcring_producer();
		~zcring_producer();
		int get_buffer_for_write();	
		int push_write();
};

struct zc_ring_consumer{
	private : 
		mpmc_queue* m_local_mpmc_que_;
		void* m_queue_;
		overflow_mpmc_queue* m_local_ovf_mpmc_que_;
		void* m_overflow_queue_;
		std::atomic<std::uint64_t>* m_local_mask_aval_produceers_ptr_;
		std::uint64_t m_local_cached_producer_idx ;
	public :
		zc_ring_consumer();
		~zc_ring_consumer();
		int pop_get_buffer();
		int pop_packet() ;
};

template <typename T>
struct alignas(std::hardware_destructive_interference_size) Payload{
	std::uint16_t m_id_msk ; /* Used between cores for payload identification can support up to 65,536 unique datatypes */
	std::uint16_t m_extra_msk ;
	std::uint64_t m_sz ;
	alignas(alignof(T)) T m_data ;

};


/* Functions Definitions*/
void __attribute__((cold , noinline )) crash_fail(const char* str ){
	std::fprintf(stderr , "%s\n" , str ) ; 
	exit(1) ;
}


template <size_t PROD , size_t CONS , int ZCRING_MAP  , size_t QUEUE_SZ >
requires zc_ring_checks<PROD>
zc_ring<PROD , CONS , ZCRING_MAP, QUEUE_SZ>::zc_ring(){
	constexpr size_t TOTAL_QUEUE_SZ = (QUEUE_SZ + 128ULL) * (PROD + 1ULL) ; 
	m_mask_available_producers_ = ((1ULL << PROD ) - 1ULL ) ;
	m_state_ = 0x00;
	m_ack_count = 0 ;
	overflow_mpmc_queue* of_mpmc_queue = reinterpret_cast<overflow_mpmc_queue*>(&(m_mpmc_queues_[0]));
	of_mpmc_queue->m_producer_idx = 0 ;
	of_mpmc_queue->m_consumer_idx  = 0 ;
	of_mpmc_queue->m_consumer_commit_idx = 0 ;
	of_mpmc_queue->m_producer_commit_idx = 0 ;
	for(auto i{1uz} ; i < PROD ; i++){
		m_mpmc_queues_[i].m_producer_idx = 0 ;
		m_mpmc_queues_[i].m_consumer_idx  = 0 ;
		m_mpmc_queues_[i].m_consumer_commit_idx = 0 ;
	}
	void* ptr = nullptr ;
	if constexpr(ZCRING_MAP == ZCRING_MAP_DEFAULT){
		 ptr = mmap(nullptr , TOTAL_QUEUE_SZ , PROT_READ |  PROT_WRITE , MAP_ANONYMOUS  | MAP_PRIVATE , -1 , 0);
	}else if constexpr (ZCRING_MAP == ZCRING_MAP_HUGE2MB) {
		 ptr = mmap(nullptr , TOTAL_QUEUE_SZ , PROT_READ |  PROT_WRITE , MAP_ANONYMOUS  | MAP_PRIVATE , -1 , 0);
	}else if constexpr (ZCRING_MAP == ZCRING_MAP_HUGE1GB) {
	}
	if (ptr == MAP_FAILED) {
			crash_fail("failed zcring init ");
	}
	mlock(ptr , TOTAL_QUEUE_SZ);
	for(auto  i{0uz} ; i < (PROD+1)  ; i++ ){
		m_queues_[i] = reinterpret_cast<void*>(reinterpret_cast<char*>(ptr) +  (i * (QUEUE_SZ + 128ULL))); 
	}

}

template <size_t PROD , size_t CONS , int ZCRING_MAP  , size_t QUEUE_SZ >
requires zc_ring_checks<PROD>
zc_ring<PROD , CONS , ZCRING_MAP, QUEUE_SZ>::~zc_ring(){
	constexpr size_t TOTAL_QUEUE_SZ = (QUEUE_SZ + 128ULL) * (PROD + 1ULL) ;
	constexpr std::uint32_t TOTAL_READERS_WRITERS = static_cast<std::uint32_t>(PROD + CONS);
	m_state_.store(0x01 , std::memory_order_relaxed);
	std::atomic_thread_fence(std::memory_order_seq_cst);

	while (m_ack_count.load(std::memory_order_relaxed) < TOTAL_READERS_WRITERS){
#if defined(__x86_64__)
		_mm_pause();
#endif 
	}

	munmap(m_queues_[0], TOTAL_QUEUE_SZ);
	
}

/* quick note on readers we use batching to add if to check the state * minmal branch cost and branch predictors will be able to pick this up */

int main(){

	return 0 ;
}
