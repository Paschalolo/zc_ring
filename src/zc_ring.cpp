
/* 
 * Author : Paschal Ahanmisi 
 * Date : October 2026 
 
Copyright (c) 2026 <pastechnology1@gmail.com>

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
 */

#include <concepts>
#include <cstddef>
#include <sched.h>
#include <stdatomic.h>
#include <unistd.h>
#include <linux/mman.h>
#include <atomic>
#include <cstdint>
#include <new>
#include <sys/mman.h>
#include <cstdlib>
#include <cstdio>
#include <type_traits>
#include <utility>
#include <thread>

/* Mask needed */ 
constexpr size_t MASK_63 {63ULL};
constexpr size_t MASK_4095 {4096ULL - 1ULL};
constexpr size_t MASK_2MB {(2ULL * 1024ULL * 1024ULL) - 1ULL};
constexpr size_t MASK_1GB {(1ULL * 1024ULL * 1024ULL * 1024ULL) - 1ULL};
constexpr size_t MASK_48bits {0xFFFFFFFFFFFFULL};
constexpr size_t MASK_32bits {0xFFFFFFFFULL};
constexpr size_t MASK_56bits {0xFFFFFFFFFFFFFFULL};
constexpr size_t MASK_FR16bits {0xFFFF000000000000ULL};
constexpr std::uint16_t MASK_LOCAL_ID {0xFF};
constexpr std::uint16_t MASK_WORKMODE {0xFF00};


/* ERROR HANDLING LIBARIES */

constexpr int ZC_ERR_FULL/* This error shows that the queue is full */ {-3};
constexpr int ZC_ERR_EMPTY/* This error shows that the queue is full */ {-4};
/* Enum Definitions */ 
enum class ZC_TYPE {
	PROD , CONSU,
};

/* To check if leader or not */
enum class CONS_LDR: std::uint8_t {
	IS_LEADER = 0x80 ,
	NOT_LEADER = 0x00, 
};

enum class WRK_STL_MODE : std::uint8_t{
	
	 NO_WORK= 0x00 , 
	 WORK_AVAILABLE = 0x01 ,
	 HUNGRY = 0x02
};
/* struct definitions */
struct __attribute__((aligned(64))) local_prod_data_t{
	void* m_addr_ ; 
	std::uint32_t m_local_curr_write_;
	std::uint32_t m_local_write_left_;
	std::uint16_t m_local_id_;/* contains localid and the work mode */
}; 

struct __attribute__((aligned(128))) local_cons_data_addr_sz {
	char m_data[128];
};

struct __attribute__((aligned(64))) local_leader_cons_data_t{
	void* m_addr_ ; 
	void* m_remote_addr_and_if_leader_; /* This contains the TicketReferal Address of your leader group and if caller is a leader */
	std::uint32_t m_local_curr_read_;
	std::uint32_t m_local_prod_cnt_;
	std::uint16_t m_local_id_ ;/* contains localid and the work mode */
	std::uint8_t m_mask ; /* mask to store stae of bits */
	std::uint16_t m_leader_check_cntdwn_; /* store when to do a sweep */
};
struct __attribute__(( aligned(64))) local_cons_data_t{
	void* m_addr_ ; 
	void* m_remote_addr_and_if_leader_; /* This contains the TicketReferal Address and if the caller is a leader */
	std::uint32_t m_local_curr_read_;
	std::uint32_t m_local_prod_cnt_;
	std::uint16_t m_local_id_ ;/* contains localid and the work mode */
	std::uint8_t m_mask ;  /* mask to store stae of bits */
};


struct __attribute__((aligned(128)))ReserveTicket{
	void* m_addr_; /* Address of work stealing from a producer queue */
	std::uint32_t m_position_;
	std::atomic<std::uint8_t> m_mask_; /* mask contains if NO_WORK , WORK_AVAILABLE , FINSHED_STEALING*/
};

static_assert(sizeof(ReserveTicket) == 128,"Sizeof Reserver Ticket is not 128" );
static_assert(sizeof(local_cons_data_t) == 64, "Sizeof local_cons_data_t is not 64" );
static_assert(sizeof(local_prod_data_t) == 64, "Sizeof local_prod_data_t is not 64" );
static_assert(sizeof(local_leader_cons_data_t) <= 128, "Sizeof local_leader_cons_data_t is greater than 128" );


struct  spsc_queue{

	/* PRODUCER*/ 
	alignas(std::hardware_destructive_interference_size * 2 )std::atomic<std::uint64_t> head_producer{0} ; 
	

	/* CONSUMER */
	/* NOTE : We seperate both data because we want to lower contention and latency at synchronization intervals and also reduce cohenrency presure on memoery*/



	/* this represents the position as to in which a new read is available
	 * This is what is displayed to work stealers to take from to read 
	 * This will be hit by cnosumers who work steal at synchronization 
	 * */
	alignas(std::hardware_destructive_interference_size* 2 )std::atomic<std::uint64_t> tail_consumer{0} ;
	

	
	

	/* checkign functions */
	bool empty() noexcept ; 
	bool full() noexcept; 
};


// alignment up function 
template <size_t ALIGNMENT>
consteval size_t rounded_alignement(size_t value){
	if((value & (ALIGNMENT-1))   == 0){
		return value ; 	
	}else {
		return (value + ALIGNMENT)  & ~(ALIGNMENT -1);
	}
}

template <size_t ALIGNMENT>
constexpr size_t rounded_alignement_dyn(size_t value){
	if((value & (ALIGNMENT-1))   == 0){
		return value ; 	
	}else {
		return (value + ALIGNMENT)  & ~(ALIGNMENT -1);
	}
}
/* CONCEPTS */

/* is a multiple of 8*/
template <size_t S >
concept is_multiple_of_8 = S % 8 == 0 ;

template <size_t S> 
concept is_properly_aligned = ((S % 2) == 0 )  && ((S% 4) == 0 ) && (S % 8 ==  0) ;

template <size_t CPN > 
concept Check_CPN = CPN < 64 ;


template <size_t SZ , typename T , size_t CPN >
concept zc_ring_requirements = is_multiple_of_8<SZ> && is_properly_aligned<alignof(T)> && 
				std::is_trivially_destructible_v<T>  &&  Check_CPN<CPN>; 
/* ZC_RING 
 * This Ring must be passed objects that are trivillay destructible passing in complex objects that handles say allocation etc or others will kill throughput by causing a non vectorizable loop to iterate thorough functions before they are used 
 * Hence if non trivial objects are used make sure you destroy the induvidual values before it is popped 
 * The queue will not be responsible for this for latency reasons 
 * i.e could handle it in destroctor  or the loop used to process your pop_bulk() 
 * */

template <typename T , size_t P /*PRODUCER*/, size_t C /* CONSUMER*/ , size_t SZ /*SIZE OF BUFFER */ ,
	  size_t BI = 8 /* batch increment i.e BATCH_SIZE * BI is how much a producer will produce or consume */ ,
	  size_t BS = 64 /*BATCH_SIZE*/,
	  size_t CS = 64 /* Cache line size*/,
	  size_t CPN = 8 /* amount of croes on a numa node* NOTE : MAX ON CPN IS 64*/
	  >
requires zc_ring_requirements<SZ,T , CPN >
struct zc_ring{
	public : 
		constexpr static  size_t LEADER_COUNT {rounded_alignement<CPN>(C) / CPN};
		zc_ring()  ;
		~zc_ring();
	/* Methods */ 
		/* personalized setup for each queue */

		template <ZC_TYPE A , typename zc_tstruct>/* Registers if this is a producer or consumer
							     It aslo regosters then consumer leader
		It also returns the id in order to be able to find the space or -1 if error  
		*/
		int init_queue(zc_tstruct* data);


		/* this returns a buffer that values can be written to 
		 * This enusres no copies are made on data transfer 
		 * This saves space and reduces instructions count spent on copying */ 
		int  get_prod_write_buffer(T** , local_prod_data_t* data , size_t sz );
		/* This pushes the bulk to the queue */
		int push_bulk(void* addr  , size_t sz);

		__attribute__((always_inline)) inline int push(){
			return push_bulk(1);
		}
		__attribute__((always_inline)) inline int push_empty(){
			return push_bulk(0);
		}
		/* This gives the buffer that conatins the values 
		 * Owners of consumers can decide to wait as long as possible to do stuff with the buffer 
		 * NOTE delayed time with the buffer will lead to blocking and that queue will not be able to move on*/
		int pop_get_buffer(local_cons_data_t* local_data ,const T** buf);
		
		/* This frees up the space in the buffer for write to begin*/
		int pop_bulk(size_t sz ) noexcept;

		__attribute__((always_inline)) inline  int pop(){
			return pop_bulk(1);
		}

		/* Static methods */ 
		constexpr static inline size_t get_batch_size() {
			return  BS;
		}
		constexpr static inline size_t get_producer_count(){
			return P;
		}
		constexpr static inline size_t get_consumer_count(){
			return C;
		}
		constexpr static inline size_t get_size(){return SZ;}
	private :
		/*spsc queue is aligned on a hardware destructive size boundary * 2 to aviod false sharing agressive prefetching and cache line contention */
		spsc_queue m_queue_[P];
		
		alignas(std::hardware_destructive_interference_size* 2 ) void* m_addrs_[P];
		void* m_remote_leader_addr_[LEADER_COUNT] ; 
		std::uint64_t m_prod_size_; /* this stores it in the count of how many batch sizes it has */
	

		/* For consumers to take work from others */
		int work_steal(size_t no_of_hungry_consumer , local_leader_cons_data_t*,  ReserveTicket* ptr) noexcept;
		void request_steal_from_leader(local_cons_data_t* local_data) noexcept ;
		int get_free_space_global(local_prod_data_t* local_data);	
		int get_written_space_global(local_cons_data_t* local_data);
		void  leader_check_and_allocation(local_leader_cons_data_t* leader) noexcept;
};

template <typename T >
struct alignas(64) Payload{
	std::uint32_t m_sz_; /* here store size and the mask of whether its junk corrupted or it has value */
	std::uint32_t m_actual_data_sz ; /* sizeof the actual data filled here  with bit of mask*/
	alignas(alignof(T)) T m_data;
	
};



// FUNCTIONS AND HELPERS
//================================================================================================ //
std::uint16_t generate_thread_id_prod(){
	static std::atomic<std::uint16_t> _th_id1{0};
	auto value = _th_id1.load(std::memory_order_acquire);
	_th_id1.fetch_add(1 ,std::memory_order_release );
	return value ;
}

template <size_t  P , size_t CPN>
std::pair<std::uint16_t , std::uint16_t> generate_thread_id_cons(){
	static std::atomic<std::uint16_t> _th_id2{0};
	static std::atomic<std::uint16_t> set{0};
	auto value = _th_id2.load(std::memory_order_acquire);
	if((set.load(std::memory_order_acquire) & (CPN -1)) == 0 ){
		set.fetch_add(1, std::memory_order_release);
	}
	if(static_cast<size_t>(value) >= P ){
		_th_id2.store(0 ,std::memory_order_release);
		return {set.load(std::memory_order_acquire), 0 };
	}
	_th_id2.fetch_add(1 ,std::memory_order_release );
	return {set.load(std::memory_order_acquire),value} ;

}

__attribute__((noinline , cold))void tear_down(){
	std::fprintf(stderr , "Failed to insitialize queue\n");
	exit(1);
}


static inline __attribute__((always_inline)) std::uint8_t extract_if_leader(void* addr) {
	return static_cast<uint8_t>(reinterpret_cast<std::uint64_t>(addr) >> 56ULL) & 0x80 ;
}

template<typename T> 
static inline __attribute__((always_inline)) T* extarct_address(void* addr){
	return  reinterpret_cast<T*>((reinterpret_cast<std::uint64_t>(addr) & MASK_48bits));
}

static inline __attribute__((always_inline)) void* designate_leadarship(void* addr ){
	return reinterpret_cast<void*>(reinterpret_cast<std::uint64_t>(addr) | 0x8000000000000000ULL);
}

static inline __attribute__((always_inline)) std::uint64_t extract_position(std::uint64_t pos){
	return pos & MASK_48bits ; 	
}

static inline __attribute__((always_inline)) std::uint64_t insert_position(std::uint64_t val, std::uint64_t pos){
	return (val & ~MASK_48bits) | (pos & MASK_48bits) ; 	
}
static inline __attribute__((always_inline)) std::uint64_t insert_xor_lane(std::uint64_t val , std::uint8_t mask ){
	return  (val & MASK_56bits) | (static_cast<std::uint64_t>(mask) << 56ULL);	
}
/* This sets whether producer or consumer are in the same lane*/
static inline __attribute__((always_inline)) std::uint8_t set_xor_lane(std::uint8_t pos){
	return pos ^ 0x80;
} 


static inline __attribute__((always_inline)) std::uint8_t extarct_xor_lane(std::uint64_t pos){
	return static_cast<std::uint8_t>((pos & 0x8000000000000000ULL) >> 63ULL);
} 
//--------------------------------------------------------




template <typename T, size_t P, size_t C, size_t SZ , size_t BI  , size_t BS , size_t CS , size_t CPN>  
requires zc_ring_requirements<SZ,T , CPN >
zc_ring<T, P, C , SZ ,  BI , BS , CS  , CPN>::zc_ring(){
	/* Regualr allocation for arays in which producer are less than a page size */
	if constexpr ((SZ/P) <= (1024ULL * 4)) {
		constexpr size_t prod_count = ((SZ/P) + 64ULL)  & ~MASK_63 ;
		m_prod_size_ = prod_count / BS ;
		for(auto i{0uz} ; i < P ; i++){
			auto ptr = aligned_alloc(64, prod_count);
			if(ptr == nullptr) {
				tear_down();
			}
			m_addrs_[i] = ptr;
		}
		
	}else if constexpr((SZ/P) <= (4096ULL * 100))/*for allocation in which producer is less than 400KB*/ {
		constexpr size_t prod_count = ((SZ/P) + 4096ULL)  & ~MASK_4095 ;
		m_prod_size_ = prod_count/BS ;
		for(auto i{0uz} ; i < P ; i++){
			void* ptr = mmap(nullptr , prod_count ,PROT_READ | PROT_WRITE , MAP_PRIVATE |MAP_ANONYMOUS , -1 , 0 ); 
			if(ptr == MAP_FAILED) {tear_down();}
			m_addrs_[i] = ptr ;
		}


	}else if constexpr((SZ/P) < (500ULL * 1024ULL * 1024ULL) /* 500MB < page sizes are 2MB here */ ){
		
		constexpr size_t prod_count = ((SZ/P) + (2 * 1024 * 1024))  & ~MASK_2MB ;
		m_prod_size_ = prod_count / BS ;
		for(auto i{0uz} ; i < P ; i++){
			void* ptr = mmap(nullptr , prod_count ,PROT_READ | PROT_WRITE , MAP_HUGETLB  | MAP_HUGE_2MB | MAP_PRIVATE |MAP_ANONYMOUS , -1 , 0 ); 
			if(ptr == MAP_FAILED) {tear_down();}
			m_addrs_[i] = ptr ;
		}

	}else if constexpr((SZ/P) >= (500ULL * 1024ULL * 1024ULL))/* 500MB or more page sizes are 1gb here */{

		constexpr size_t prod_count = ((SZ/P) + (1ULL * 1024ULL * 1024ULL * 1024ULL))  & ~MASK_1GB ;
		m_prod_size_ = prod_count / BS ;
		for(auto i{0uz} ; i < P ; i++){
			void* ptr = mmap(nullptr , prod_count ,PROT_READ | PROT_WRITE , MAP_HUGETLB | MAP_HUGE_1GB| MAP_PRIVATE |MAP_ANONYMOUS , -1 , 0 ); 
			if(ptr == MAP_FAILED) {tear_down();}
			m_addrs_[i] = ptr ;
		}
	}

	// Creation of space for the ticket reservation in Consumer leaders 
	for(auto i{0uz} ; i < LEADER_COUNT ; i++){

		void* tmp_addr = aligned_alloc(128, (128ULL * CPN));
		if(tmp_addr == nullptr) {
			tear_down();
		}
		m_remote_leader_addr_[i] = tmp_addr;
	}

}

template <typename T, size_t P, size_t C, size_t SZ , size_t BI ,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
zc_ring<T, P , C ,SZ , BI ,  BS , CS , CPN>::~zc_ring(){
	// for now in shutdown 	to shutdown 
	for(auto i {0uz} ; i < P ; i++){
		munmap(m_addrs_[i], m_prod_size_);
	}

	for(auto i{0uz} ; i < LEADER_COUNT ; i++){
		free(m_remote_leader_addr_[i]);
	}
}


template <typename T, size_t P, size_t C, size_t SZ , size_t BI  , size_t BS , size_t CS , size_t CPN>  
requires zc_ring_requirements<SZ,T , CPN >
int zc_ring<T, P, C , SZ ,  BI , BS , CS , CPN >::work_steal(size_t d_count  ,local_leader_cons_data_t* leader , ReserveTicket* reserve_addr) noexcept {
	if(!reserve_addr) return -1;

	size_t count = 0 ; 
	for(auto i{0uz} ; i < 64 ; i++){
		count += ((d_count >> i ) & 0x01);
	}
	for(auto i{0uz} ; i < P ; i++){
		
		auto prod_head =m_queue_[i].head_producer.load(std::memory_order_acquire);
		auto prod_mask =extarct_xor_lane(prod_head);
		prod_head = extract_position(prod_head);
	
		auto cons_tail = m_queue_.tail_consumer.load(std::memory_order_acquire);
		auto cons_mask = extarct_xor_lane(cons_tail);
		cons_tail = extract_position(cons_tail);

		if((prod_head == cons_tail) && (prod_mask == cons_mask) ){
			continue ;
		}
// remmember push and pop deos coleasing of hadling taken back memory	
	}
	return 0; /* Meaning error for no free lunch to steal */
}


template <typename T, size_t P, size_t C, size_t SZ ,size_t BI ,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
template <ZC_TYPE A , typename zc_tstruct> 
int zc_ring<T, P , C ,SZ ,  BI , BS , CS , CPN>::init_queue(zc_tstruct* data){
	if(!data){
		return -1; /* EROOR */
	}
	if constexpr ((A == ZC_TYPE::PROD) && std::is_same_v<zc_tstruct ,local_prod_data_t > ) {
		auto id = generate_thread_id_prod();
	 	auto ptr = m_addrs_[id];
		new (data) local_prod_data_t{ptr ,0,0 , id};
		return id; 
	
	}else if constexpr ((A == ZC_TYPE::CONSU) && std::is_same_v<zc_tstruct , local_cons_data_t>) {
		auto [section, id] = generate_thread_id_cons<P , CPN>(); 
	 	auto ptr = m_addrs_[id];
		if(!(id & static_cast<std::uint16_t>(CPN -1))){ /* if it is a multiple then they are leaders */
			auto ticker_buffer = m_remote_leader_addr_[section]; 
			ticker_buffer = designate_leadarship(ticker_buffer); 
			new (data) local_leader_cons_data_t{ptr , ticker_buffer, 0 , 0 , id , 0 , 0};
			auto resever_ticket_ptr = reinterpret_cast<ReserveTicket*>(m_remote_leader_addr_[section]);
			for(auto i {0uz} ; i < CPN ; i++){
				resever_ticket_ptr[i].m_mask_ = std::to_underlying(WRK_STL_MODE::NO_WORK);
			}
		}else {
			auto ticker_buffer = m_remote_leader_addr_[section]; 
			new (data) local_cons_data_t{ptr , ticker_buffer , 0 ,0 , id , 0 };
			return id ;
	}
	}else {
		static_assert(false, "This type doesnot exit " );
	}
}


template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
int  zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::get_prod_write_buffer(T** data , local_prod_data_t* local_data ,size_t sz ){
	if(!data && !local_data){
		return -1 ; /* ERROR */
	}
	constexpr size_t alignmentOfT = alignof(T) < 64 ? alignof(T) : 64 ;
	constexpr size_t payload_sz_alignment = (alignmentOfT <=(sizeof(std::uint64_t)  ) ) ? (sizeof(std::uint64_t) )  : alignmentOfT;
	std::size_t tmp1 = (payload_sz_alignment + (sizeof(T) * sz)) & ~(BS -1) ; 
	std::size_t BS_cnt = tmp1 / BS ; 

	auto ptr_buf = local_data->m_addr_ ;
start:
	auto buf_space_left = static_cast<std::uint64_t>(local_data->m_local_write_left_);
	auto pos_ = (static_cast<size_t>(local_data->m_local_curr_write_) )   * BS;
	if(buf_space_left == 0 )/* unlikely*/{
		int ret =get_free_space_global(local_data); /* a nono linline functions to take from global space and fill in local elements */
		if(ret <= 0) {return ret ;}
		goto start;

	}else if (buf_space_left <= BS_cnt ){
		// increment local read left we should take this out of inlitn 
		
		auto py_ptr = reinterpret_cast<Payload<T>*>(reinterpret_cast<unsigned char*>(ptr_buf) + pos_ );
		py_ptr->m_sz_ = buf_space_left;
		*data = reinterpret_cast<T*>(reinterpret_cast<unsigned char*>(py_ptr)+ payload_sz_alignment);
		local_data->m_local_write_left_ = 0;
		local_data->m_local_curr_write_ += buf_space_left ;
		return ((buf_space_left * BS ) - payload_sz_alignment)  / sizeof(T) ;
	}

	local_data->m_local_write_left_ = static_cast<std::uint32_t>(buf_space_left - BS_cnt); 
	auto py_ptr = reinterpret_cast<Payload<T>*>(reinterpret_cast<unsigned char*>(ptr_buf) + pos_ );
	*data = reinterpret_cast<T*>(reinterpret_cast<unsigned char*>(py_ptr) + payload_sz_alignment);	
	py_ptr->m_sz_ = static_cast<std::uint32_t>(BS_cnt) ; 
	local_data->m_local_curr_write_ += BS_cnt ;
	return ((BS_cnt * BS ) - payload_sz_alignment)  / sizeof(T) ;


}
/* something missing here about ordering */
template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
__attribute__((noinline)) int zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::get_free_space_global(local_prod_data_t* local_data){
	auto id = local_data->m_local_id_ ;	
	auto prod_head =m_queue_[id].head_producer.load(std::memory_order_acquire);
	auto prod_mask =extarct_xor_lane(prod_head);
	prod_head = extract_position(prod_head);
	
	auto cons_tail = m_queue_.tail_consumer.load(std::memory_order_acquire);
	auto cons_mask = extarct_xor_lane(cons_tail);
	cons_tail = extract_position(cons_tail);
	if((prod_head == cons_tail) && (prod_mask != cons_mask) ){

		return ZC_ERR_FULL ;
	}
	auto v1 = prod_head + BI ;
	auto total_bth_cnt = BI ;
	auto new_prod_head = v1 & (m_prod_size_-1) ; 
	auto check_if_overflow = v1 & (~(m_prod_size_-1));/* This checks for overflow */
	if(check_if_overflow){
		prod_mask = set_xor_lane(prod_mask);
		if(new_prod_head > cons_tail){
			new_prod_head = cons_tail ;
			total_bth_cnt = (m_prod_size_ - prod_head) + (new_prod_head ); 
		}

	}
		
	local_data->m_local_write_left_ =  static_cast<std::uint32_t>(total_bth_cnt) ; 
	local_data->m_local_curr_write_ =prod_head ;
	new_prod_head = insert_xor_lane(new_prod_head, prod_mask);
	m_queue_[id].head_producer.store(new_prod_head , std::memory_order_release);
	return static_cast<std::int32_t>(total_bth_cnt);	
	
}
// Use proper alignement on your values 
template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN > 
requires zc_ring_requirements<SZ,T , CPN >
int   zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::push_bulk(void* addr , size_t sz ){
	if(!addr){return -1; /* ERROR */}
	constexpr size_t alignmentOfT = alignof(T) < 64 ? alignof(T) : 64 ;
	constexpr size_t payload_sz_alignment = ((sizeof(std::uint32_t) * 2 ) <= alignmentOfT) ? (sizeof(std::uint32_t)* 2 )  : alignmentOfT;
	*reinterpret_cast<Payload<T>*>(reinterpret_cast<unsigned char*>(addr) - payload_sz_alignment )->m_actual_data_sz = sz;

	/* handle for whenn its remote */
}



template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
int zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::pop_get_buffer( local_cons_data_t* local_data, const T** buf){
	if(!buf && !local_data){
		return -1; /* ERROR */
	}
	
	constexpr size_t alignmentOfT = alignof(T) < 64 ? alignof(T) : 64 ;
	constexpr size_t payload_sz_alignment = ((sizeof(std::uint32_t) * 2 ) <= alignmentOfT) ? (sizeof(std::uint32_t)* 2 )  : alignmentOfT;

	auto cpy_glob_prod = local_data->m_local_prod_cnt_ ; 
	auto cns_pos = local_data->m_local_curr_read_ ;	
	if(cpy_glob_prod  == cns_pos ){
		/* function that flushes and takes more sapce */
		auto ret = get_written_space_global(local_data);
		return  ret ;

	}
	auto ptr = reinterpret_cast<unsigned char*>(local_data->m_addr_) + (cns_pos * BS);
	auto payload_BS_cnt= *reinterpret_cast<Payload<T>*>(ptr)->m_sz_;
	auto v1 = static_cast<std::uint64_t>(cns_pos) + payload_BS_cnt; 
	auto new_curr = v1 & (m_prod_size_-1) ; 
	auto check_if_overflow = v1 & (~(m_prod_size_-1));/* This checks for overflow */

	local_data->m_local_curr_read_ = new_curr;
	if(check_if_overflow){
		local_data->m_mask = set_xor_lane(local_data->m_mask);
	}
	auto sz = *reinterpret_cast<Payload<T>*>(ptr)->m_actual_data_sz ;
	if(sz == 0 ) {
		*buf = nullptr ;
		return -2; /* chnage this to error of empty buffer */ 
	}
	*buf = reinterpret_cast<const T*>(ptr+ payload_sz_alignment);
	auto leader = extract_if_leader(local_data->m_remote_addr_and_if_leader_);
	// check to see if any work stealing requests
	if(leader){ /* could add here a number count so as not to call leader on ever iteration*/
		 leader_check_and_allocation(reinterpret_cast<local_leader_cons_data_t*>(local_data));	
	}
	return sz ;
}


template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
 void zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::request_steal_from_leader(local_cons_data_t* local_data) noexcept{
	auto reserve_addr = extarct_address<ReserveTicket>(local_data->m_remote_addr_and_if_leader_);
	auto id =local_data->m_local_id_ ;
	reserve_addr[id].m_mask_= std::to_underlying(WRK_STL_MODE::HUNGRY);
}


template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
__attribute__((noinline)) int zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::get_written_space_global(local_cons_data_t* local_data){
		
	auto id = local_data->m_local_id_ ;	
	auto prod_head =m_queue_[id].head_producer.load(std::memory_order_acquire);
	auto prod_mask =extarct_xor_lane(prod_head);
	prod_head = extract_position(prod_head);

	auto cons_tail =  static_cast<std::uint64_t>(local_data->m_local_curr_read_);
	auto cons_mask  = local_data->m_mask ;
	// auto cons_mask = extarct_xor_lane(cons_tail);


	if((prod_head == cons_tail) && (prod_mask == cons_mask) ){
		request_steal_from_leader(local_data);
		return ZC_ERR_EMPTY ;
	}
	
	local_data->m_local_curr_read_ = static_cast<std::uint32_t>(cons_tail);
	local_data->m_local_prod_cnt_ = prod_head;
	cons_tail = insert_xor_lane(cons_tail, cons_mask);
	m_queue_[id].tail_consumer.store(cons_tail , std::memory_order_release);
	return 0;

}

template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
__attribute__((noinline)) void  zc_ring<T, P , C ,SZ , BI , BS , CS , CPN>::leader_check_and_allocation(local_leader_cons_data_t* leader) noexcept{
	auto referalTicketptr =extarct_address<ReserveTicket>(leader->m_remote_addr_and_if_leader_);
	size_t count {0};
	for(auto i {0uz} ; i < CPN ; i++){
		std::uint8_t mask =referalTicketptr[i].m_mask_.load(std::memory_order_acquire);
		if(mask == std::to_underlying(WRK_STL_MODE::HUNGRY)){
			 count |= (1ULL << i); 
		} 
	}
	if(count == 0 ){return ;}
	
	/* work steal will handle puting all the neccesary elements in the reserve_address*/
	work_steal(count,referalTicketptr);
	return ;	
} 




template <typename T, size_t P, size_t C, size_t SZ ,size_t BI,  size_t BS , size_t CS , size_t CPN> 
requires zc_ring_requirements<SZ,T , CPN >
int zc_ring<T, P , C ,SZ , BI , BS , CS ,CPN>::pop_bulk( size_t sz ) noexcept{
 	/* idea run a check at a certain count to flush buffr if not already flushed*/
	/* idea for pop hold onto the real atomic take a cache set and only change when my local is zero we might get into starvation but is less compilicated than hammering the atomic everysingle time or use an atomic to hammer on write   */
	return sz ;
}
int main(){
	// [[maybe_unused]]volatile zc_ring<int,2 , 2 , 4096> p_ring {};
	return 0 ;
}
