#pragma once

#include <CryCore/Assert/CigAssert.h>
#include <CryCore/Function/CigTemporaryFunction.h>
#include <EASTL/vector.h>
#include <cstddef>
#include <cstdint>

namespace cig
{
	enum EDiffType : int32_t
	{
		Keep = 0,
		Insert = 1,
		Delete = 2,
		Replace = 3,
	};

	template <typename T>
	struct SDiffEdit
	{
		EDiffType m_type = EDiffType::Keep;
		const T* m_pOriginal = nullptr;
		const T* m_pFinal = nullptr;
	};

	namespace impl
	{
		class CVoidArrayView
		{
		public:
			CVoidArrayView(const void* pStart, size_t numElements, size_t stride)
				: m_pStart(pStart)
				, m_numElements(numElements)
				, m_stride(stride)
			{
			}

			const void* operator[](size_t index) const;

			const void* m_pStart = nullptr;
			const size_t m_numElements = 0;
			const size_t m_stride = 0;
		};

		class CDiffMyers
		{
		public:
			enum class EDirection : uint32_t
			{
				Up = 0,
				Left = 1,
				Both = 2,
			};

			struct STraceEntry
			{
				size_t m_furthestRow = 0;
				EDirection m_direction = EDirection::Up;
			};

			CDiffMyers(const CVoidArrayView* pOriginal, const CVoidArrayView* pFinal)
				: m_originalSequence(pOriginal)
				, m_finalSequence(pFinal)
			{
			}

			void ComputeTable(CigTemporaryFunction<bool(const void*, const void*)>& equals);
			static int64_t TraceIndex(int64_t numEdits, int64_t diagonalIndex);

			const CVoidArrayView* m_originalSequence = nullptr;
			const CVoidArrayView* m_finalSequence = nullptr;
			eastl::vector<STraceEntry, eastl::allocator> m_traceHistory;
			int64_t m_numInsertsAndDeletes = -1;
		};

		eastl::vector<SDiffEdit<void>, eastl::allocator> DiffMyersImpl(
			const void* pStartOriginal,
			size_t numOriginal,
			const void* pStartFinal,
			size_t numFinal,
			size_t stride,
			CigTemporaryFunction<bool(const void*, const void*)>&& equals);
	}

	template <typename T, typename Equals>
	eastl::vector<SDiffEdit<T>, eastl::allocator> DiffMyers(
		const T* pStartOriginal,
		size_t numOriginal,
		const T* pStartFinal,
		size_t numFinal,
		Equals&& equals)
	{
		eastl::vector<SDiffEdit<void>, eastl::allocator> rawEdits = impl::DiffMyersImpl(
			pStartOriginal,
			numOriginal,
			pStartFinal,
			numFinal,
			sizeof(T),
			CigTemporaryFunction<bool(const void*, const void*)>(
				[&equals](const void* pLhs, const void* pRhs)
				{
					return equals(*static_cast<const T*>(pLhs), *static_cast<const T*>(pRhs));
				}));

		eastl::vector<SDiffEdit<T>, eastl::allocator> typedEdits;
		typedEdits.reserve(rawEdits.size());
		for (const SDiffEdit<void>& rawEdit : rawEdits)
		{
			SDiffEdit<T> typed;
			typed.m_type = rawEdit.m_type;
			typed.m_pOriginal = static_cast<const T*>(rawEdit.m_pOriginal);
			typed.m_pFinal = static_cast<const T*>(rawEdit.m_pFinal);
			typedEdits.push_back(typed);
		}
		return typedEdits;
	}
}
