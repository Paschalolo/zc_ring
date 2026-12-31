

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

template <size_t PROD /* No. of producers*/ , size_t CONS /* No. of consumers */>
struct __attribute__((aligned(HD_INFRENCE2))) zc_ring {
	/* We have currently mask count of producers up to 63 threads with extra queue for overflow 
	 * NOTE : the consumers can scale up to massive counts */
	alignas(HD_INFRENCE2) std::atomic<std::uint64_t> m_mask_available_producers_;

	alignas(HD_INFRENCE2) mpmc_queue m_mpmc_queues_[PROD];
	void* m_queues_[PROD] ;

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

int main(){

	return 0 ;
}
