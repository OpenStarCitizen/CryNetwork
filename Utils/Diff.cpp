#include "StdAfx.h"
#include "Diff.h"
#include <CryCore/Assert/CigAssert.h>
#include <CryCore/CrySystemHelper.h>
#include <algorithm>
#include <cstdint>

namespace cig
{
	namespace impl
	{
		const void* CVoidArrayView::operator[](size_t index) const
		{
			CRY_ASSERT(index < m_numElements);
			return static_cast<const char*>(m_pStart) + m_stride * index;
		}

		int64_t CDiffMyers::TraceIndex(int64_t numEdits, int64_t diagonalIndex)
		{
			CRY_ASSERT(0 <= numEdits);
			CRY_ASSERT((-numEdits <= diagonalIndex) || (diagonalIndex <= numEdits));
			CRY_ASSERT(((diagonalIndex + numEdits) & 1) == 0);
			const int64_t baseOffset = numEdits * (numEdits + 1) / 2;
			const int64_t diagonalOffset = (numEdits + diagonalIndex) / 2;
			CRY_ASSERT((0 <= diagonalOffset) || (diagonalOffset <= numEdits));
			return baseOffset + diagonalOffset;
		}

		void CDiffMyers::ComputeTable(CigTemporaryFunction<bool(const void*, const void*)>& equals)
		{
			const size_t numOriginal = m_originalSequence->m_numElements;
			const size_t numFinal = m_finalSequence->m_numElements;
			m_traceHistory.clear();

			const int64_t maxEdits = static_cast<int64_t>(numOriginal + numFinal);
			const size_t traceCapacity = static_cast<size_t>((maxEdits + 1) * (maxEdits + 2) / 2);
			m_traceHistory.reserve(traceCapacity);

			for (int64_t numEdits = 0; numEdits <= maxEdits; ++numEdits)
			{
				for (int64_t diagonal = -numEdits; diagonal <= numEdits; diagonal += 2)
				{
					EDirection direction = EDirection::Up;
					size_t row = 0;

					if (numEdits != 0)
					{
						if (diagonal == -numEdits)
						{
							direction = EDirection::Up;
							row = m_traceHistory[static_cast<size_t>(TraceIndex(numEdits - 1, diagonal + 1))].m_furthestRow;
						}
						else if (diagonal == numEdits)
						{
							direction = EDirection::Left;
							row = m_traceHistory[static_cast<size_t>(TraceIndex(numEdits - 1, diagonal - 1))].m_furthestRow + 1;
						}
						else
						{
							const size_t fromLeftRow = m_traceHistory[static_cast<size_t>(TraceIndex(numEdits - 1, diagonal - 1))].m_furthestRow + 1;
							const size_t fromUpRow = m_traceHistory[static_cast<size_t>(TraceIndex(numEdits - 1, diagonal + 1))].m_furthestRow;
							if (fromLeftRow < fromUpRow)
							{
								direction = EDirection::Up;
								row = fromUpRow;
							}
							else if (fromLeftRow > fromUpRow)
							{
								direction = EDirection::Left;
								row = fromLeftRow;
							}
							else
							{
								direction = EDirection::Both;
								row = fromLeftRow;
							}
						}
					}

					int64_t colSigned = static_cast<int64_t>(row) - diagonal;
					CRY_ASSERT(colSigned >= 0);
					size_t col = static_cast<size_t>(colSigned);

					while (row < numOriginal && col < numFinal && equals((*m_originalSequence)[row], (*m_finalSequence)[col]))
					{
						++row;
						++col;
					}

					m_traceHistory.push_back(STraceEntry{ row, direction });
					if (row >= numOriginal && col >= numFinal)
					{
						m_numInsertsAndDeletes = numEdits;
						return;
					}
				}
			}

			CryFatalError("No edit path found");
		}

		static void AddMatchingPrefix(
			const CVoidArrayView& originalSequence,
			const CVoidArrayView& finalSequence,
			CigTemporaryFunction<bool(const void*, const void*)>& equals,
			eastl::vector<SDiffEdit<void>, eastl::allocator>& edits)
		{
			const size_t minCount = std::min(originalSequence.m_numElements, finalSequence.m_numElements);
			for (size_t i = 0; i < minCount; ++i)
			{
				const void* pOriginal = originalSequence[i];
				const void* pFinal = finalSequence[i];
				if (!equals(pOriginal, pFinal))
				{
					break;
				}
				edits.emplace_back(SDiffEdit<void>{ EDiffType::Keep, pOriginal, pFinal });
			}
		}

		static void AddMissingSuffix(
			const CVoidArrayView& originalSequence,
			const CVoidArrayView& finalSequence,
			eastl::vector<SDiffEdit<void>, eastl::allocator>& edits)
		{
			for (size_t i = edits.size(); i < originalSequence.m_numElements; ++i)
			{
				edits.emplace_back(SDiffEdit<void>{ EDiffType::Delete, originalSequence[i], nullptr });
			}
			for (size_t i = edits.size(); i < finalSequence.m_numElements; ++i)
			{
				edits.emplace_back(SDiffEdit<void>{ EDiffType::Insert, nullptr, finalSequence[i] });
			}
		}

		static size_t GetMatchingSuffixLength(
			const CVoidArrayView& originalSequence,
			const CVoidArrayView& finalSequence,
			CigTemporaryFunction<bool(const void*, const void*)>& equals)
		{
			if (originalSequence.m_numElements == 0 || finalSequence.m_numElements == 0)
			{
				return 0;
			}

			size_t origIdx = originalSequence.m_numElements - 1;
			size_t finalIdx = finalSequence.m_numElements - 1;
			size_t suffixLen = 0;

			while (true)
			{
				if (!equals(originalSequence[origIdx], finalSequence[finalIdx]))
				{
					break;
				}
				++suffixLen;
				if (origIdx == 0 || finalIdx == 0)
				{
					break;
				}
				--origIdx;
				--finalIdx;
			}

			return suffixLen;
		}

		static void ConvertDeleteInsertPairs(size_t startIndex, eastl::vector<SDiffEdit<void>, eastl::allocator>& edits)
		{
			size_t writeIdx = startIndex;
			size_t readIdx = startIndex;

			while (readIdx < edits.size())
			{
				if (readIdx + 1 < edits.size())
				{
					const SDiffEdit<void>& curr = edits[readIdx];
					const SDiffEdit<void>& next = edits[readIdx + 1];
					if (curr.m_type == EDiffType::Delete && next.m_type == EDiffType::Insert)
					{
						edits[writeIdx] = SDiffEdit<void>{ EDiffType::Replace, curr.m_pOriginal, next.m_pFinal };
						++readIdx;
						++writeIdx;
						++readIdx;
						continue;
					}
					if (curr.m_type == EDiffType::Insert && next.m_type == EDiffType::Delete)
					{
						edits[writeIdx] = SDiffEdit<void>{ EDiffType::Replace, next.m_pOriginal, curr.m_pFinal };
						++readIdx;
						++writeIdx;
						++readIdx;
						continue;
					}
				}

				if (writeIdx != readIdx)
				{
					edits[writeIdx] = edits[readIdx];
				}
				++writeIdx;
				++readIdx;
			}

			edits.resize(writeIdx);
		}

		template <typename TDiffer>
		eastl::vector<SDiffEdit<void>, eastl::allocator> DiffEngine(
			const void* pStartOriginal,
			size_t numOriginal,
			const void* pStartFinal,
			size_t numFinal,
			size_t stride,
			CigTemporaryFunction<bool(const void*, const void*)>& equals)
		{
			eastl::vector<SDiffEdit<void>, eastl::allocator> edits;
			edits.reserve(numOriginal + numFinal);

			const CVoidArrayView originalView(pStartOriginal, numOriginal, stride);
			const CVoidArrayView finalView(pStartFinal, numFinal, stride);

			AddMatchingPrefix(originalView, finalView, equals, edits);
			const size_t prefixLength = edits.size();
			if (prefixLength == numOriginal || prefixLength == numFinal)
			{
				AddMissingSuffix(originalView, finalView, edits);
				return edits;
			}

			const size_t suffixLength = GetMatchingSuffixLength(originalView, finalView, equals);
			const CVoidArrayView trimmedOriginal(
				originalView[prefixLength],
				numOriginal - suffixLength - prefixLength,
				stride);
			const CVoidArrayView trimmedFinal(
				finalView[prefixLength],
				numFinal - suffixLength - prefixLength,
				stride);

			TDiffer differ(&trimmedOriginal, &trimmedFinal);
			differ.ComputeTable(equals);

			int64_t numEdits = differ.m_numInsertsAndDeletes;
			if (numEdits >= 0)
			{
				size_t row = trimmedOriginal.m_numElements;
				size_t col = trimmedFinal.m_numElements;
				const size_t middleStart = edits.size();
				int prevStepType = 1;

				while (true)
				{
					size_t targetRow = 0;
					const int64_t diagonal = static_cast<int64_t>(row) - static_cast<int64_t>(col);
					int stepType = 1;

					if (numEdits != 0)
					{
						const typename TDiffer::EDirection dir = differ.m_traceHistory[static_cast<size_t>(TDiffer::TraceIndex(numEdits, diagonal))].m_direction;
						if (dir == TDiffer::EDirection::Up || (dir == TDiffer::EDirection::Both && prevStepType == 1))
						{
							prevStepType = 0;
							stepType = 1;
							targetRow = differ.m_traceHistory[static_cast<size_t>(TDiffer::TraceIndex(numEdits - 1, diagonal + 1))].m_furthestRow;
						}
						else if (dir == TDiffer::EDirection::Left || dir == TDiffer::EDirection::Both)
						{
							prevStepType = 1;
							stepType = 2;
							targetRow = differ.m_traceHistory[static_cast<size_t>(TDiffer::TraceIndex(numEdits - 1, diagonal - 1))].m_furthestRow + 1;
						}
					}

					while (row > targetRow)
					{
						--row;
						--col;
						edits.emplace_back(SDiffEdit<void>{ EDiffType::Keep, trimmedOriginal[row], trimmedFinal[col] });
					}

					if (numEdits == 0)
					{
						break;
					}

					if (stepType == 1)
					{
						--col;
						edits.emplace_back(SDiffEdit<void>{ EDiffType::Insert, nullptr, trimmedFinal[col] });
					}
					else if (stepType == 2)
					{
						--row;
						edits.emplace_back(SDiffEdit<void>{ EDiffType::Delete, trimmedOriginal[row], nullptr });
					}
					else
					{
						CRY_ASSERT_MESSAGE(false, "Unexpected value in switch %d", stepType);
					}

					--numEdits;
					if (numEdits < 0)
					{
						break;
					}
				}

				std::reverse(edits.begin() + middleStart, edits.end());
			}

			ConvertDeleteInsertPairs(prefixLength, edits);

			if (suffixLength != 0)
			{
				size_t origSuffixIdx = numOriginal - suffixLength;
				size_t finalSuffixIdx = numFinal - suffixLength;
				for (size_t remaining = suffixLength; remaining != 0; --remaining)
				{
					edits.emplace_back(SDiffEdit<void>{ EDiffType::Keep, originalView[origSuffixIdx], finalView[finalSuffixIdx] });
					++origSuffixIdx;
					++finalSuffixIdx;
				}
			}

			return edits;
		}

		eastl::vector<SDiffEdit<void>, eastl::allocator> DiffMyersImpl(
			const void* pStartOriginal,
			size_t numOriginal,
			const void* pStartFinal,
			size_t numFinal,
			size_t stride,
			CigTemporaryFunction<bool(const void*, const void*)>&& equals)
		{
			return DiffEngine<CDiffMyers>(pStartOriginal, numOriginal, pStartFinal, numFinal, stride, equals);
		}
	}
}
