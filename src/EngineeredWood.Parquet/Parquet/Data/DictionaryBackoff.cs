// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Parquet.Data;

/// <summary>
/// One leaf column's memory, across a file's row groups, of how its dictionary trials went (#1222): after a refusal
/// the column's next chunks skip the trial, for a window that doubles with each refusal in a row.
/// </summary>
/// <remarks>
/// <para>A refused trial costs the most where a row group is small: the first-page test samples up to
/// <see cref="DictionaryEncoder.FirstPageBytes"/> of a chunk's values, which at 122,880 rows is every value of an
/// eight-byte column, hashed and then thrown away. Measured there, a refused column wrote 4 to 20 times slower than
/// with the dictionary off, in every row group.</para>
/// <para>The window is 1, 2, 4, then <see cref="MaxSkip"/> chunks: a column that never pays is tried in one chunk of
/// nine, and one whose values turn dictionary-friendly partway through a file goes at most <see cref="MaxSkip"/>
/// chunks without a dictionary. A kept dictionary resets the window. parquet-mr and arrow-cpp try in every row group.</para>
/// <para>It also keeps the last tried chunk's trial (<see cref="LastTrial"/>, #1227): the next chunk's dictionary
/// takes its test early when that trial was decided on less than a first page, and sizes its table to a kept
/// dictionary's entries rather than growing to them again.</para>
/// <para>Each instance belongs to one leaf column, whose chunks are opened and finished on one thread at a time.</para>
/// </remarks>
internal sealed class DictionaryBackoff
{
    /// <summary>The most chunks skipped after a refusal.</summary>
    internal const int MaxSkip = 8;

    /// <summary>The chunks the next refusal skips, or 0 when none has been refused since the last kept one.</summary>
    private int _window;

    /// <summary>The chunks still to skip.</summary>
    private int _skipping;

    /// <summary>Whether a chunk opened now tries a dictionary. Called once per chunk, as it is opened.</summary>
    public bool TryNextChunk()
    {
        if (_skipping == 0)
            return true;
        _skipping--;
        return false;
    }

    /// <summary>The last tried chunk's trial, or null before the first or when it was recorded without one.</summary>
    public DictionaryTrial? LastTrial { get; private set; }

    /// <summary>Records a tried chunk's outcome: whether it kept its dictionary, and how its trial went.</summary>
    public void Record(bool kept, DictionaryTrial? trial = null)
    {
        LastTrial = trial;

        if (kept)
        {
            _window = 0;
            _skipping = 0;
            return;
        }

        _window = _window == 0 ? 1 : Math.Min(_window * 2, MaxSkip);
        _skipping = _window;
    }
}

/// <summary>
/// How a chunk's dictionary trial went, for the next chunk of the same leaf column (#1227).
/// </summary>
/// <param name="Kept">Whether the chunk kept its dictionary.</param>
/// <param name="SampledShort">
/// Whether the next chunk may take its test early on this verdict
/// (<see cref="DictionaryEncoder.DictionaryBuilder.GivesEarlyVerdict"/>): it was taken on less than
/// <see cref="DictionaryEncoder.FirstPageBytes"/> of values, and is not a refusal at a checkpoint.
/// </param>
/// <param name="Values">The chunk's non-null values.</param>
/// <param name="Entries">A kept dictionary's entries, else 0.</param>
/// <param name="PageBytes">A kept dictionary's page bytes, else 0.</param>
internal readonly record struct DictionaryTrial(bool Kept, bool SampledShort, long Values, int Entries, long PageBytes);
