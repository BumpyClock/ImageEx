// ABOUTME: Singleton managing ImageEx disk cache lifecycle, in-flight deduplication,
// ABOUTME: shared HttpClient, and cleanup orchestration with TTL and LRU eviction.

#nullable enable

using System.Collections.Concurrent;
using System.Buffers;
using System.Diagnostics;
using System.Net.Http;
using System.Runtime.InteropServices.WindowsRuntime;
using ImageEx;
using Microsoft.UI.Dispatching;
using Windows.Graphics.Imaging;
using Windows.Storage.Streams;

namespace ImageEx.Cache;

/// <summary>
/// Singleton managing the ImageEx disk cache lifecycle including downloads,
/// in-flight deduplication, and cleanup orchestration.
/// </summary>
/// <remarks>
/// This class uses a static singleton and typically lives for the app lifetime.
/// It also implements <see cref="IDisposable"/> so tests and explicit host shutdown can flush and tear down resources deterministically.
/// </remarks>
internal sealed partial class ImageExCacheManager : IDisposable, IAsyncDisposable
{
    /// <summary>
    /// Singleton instance.
    /// </summary>
    private static readonly Lazy<ImageExCacheManager> s_instance = new(() => new ImageExCacheManager());

    public static ImageExCacheManager Instance => s_instance.Value;

    private readonly ImageExDiskCache _diskCache;
    private readonly HttpClient _httpClient;
    private readonly ConcurrentDictionary<string, Lazy<SharedDownload>> _inFlightDownloads = new();
    private readonly Dictionary<string, LinkedListNode<DownloadFailure>> _recentDownloadFailures = new();
    private readonly LinkedList<DownloadFailure> _downloadFailureOrder = new();
    private readonly object _downloadFailuresGate = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, CacheWriteLock> _cacheWriteLocks = new();
    private readonly object _cacheWriteLocksGate = new();
    private readonly SemaphoreSlim _cleanupLock = new(1, 1);
    private readonly SemaphoreSlim _downloadConcurrency;
    private readonly SemaphoreSlim _decodeConcurrency;
    private readonly SemaphoreSlim _decodePersistenceConcurrency;
    private readonly object _lifetimeGate = new();
    private readonly long _maximumSourceBytes;
    private readonly TimeSpan _bodyIdleTimeout;
    private DateTimeOffset _lastCleanup = DateTimeOffset.MinValue;
    private bool _initialSizeScanned;
    private bool _disposed;
    private int _activeOperations;
    private TaskCompletionSource? _operationsDrained;
    private Task? _disposeTask;
    private const int TelemetrySampleInterval = 50;
    private const int MaxRasterDecodeBytes = 8 * 1024 * 1024;
    private const int MaxRasterDecodePixels = MaxRasterDecodeBytes / 4;
    private const int MaxSmallDecodedImageCacheEntries = 128;
    private const long MaxSmallDecodedImageCacheBytes = 32L * 1024 * 1024;
    private const long MaxSmallDecodedImageCacheEntryBytes = 2L * 1024 * 1024;
    private const int MaxSmallDecodedImageCacheDimension = 512;
    private const int MaxRecentDownloadFailures = 1024;
    private static readonly TimeSpan DownloadFailureBackoff = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan TransientDownloadFailureBackoff = TimeSpan.FromSeconds(5);
    private readonly object _smallDecodedImageCacheLock = new();
    private readonly Dictionary<string, SmallDecodedImageCacheEntry> _smallDecodedImageCache = new();
    private readonly LinkedList<string> _smallDecodedImageCacheLru = new();
    private long _smallDecodedImageCacheBytes;
    private static long _telemetryRequestCount;
    private static long _telemetryCacheHitCount;
    private static long _telemetryCacheMissCount;
    private static long _telemetryDownloadStartCount;
    private static long _telemetryDownloadSuccessCount;
    private static long _telemetryDownloadFailureCount;
    private static long _telemetryDownloadByteCount;
    private static long _telemetryCacheWriteStartCount;
    private static long _telemetryCacheWriteCompleteCount;
    private static long _telemetryCacheWriteWaitMsTotal;
    private static long _telemetryActiveCacheWriteCount;
    private static long _telemetryPeakActiveCacheWriteCount;
    private static long _telemetryCacheWriteLockRemovalCount;
    private static long _telemetryFileDecodeStartCount;
    private static long _telemetryByteDecodeStartCount;
    private static long _telemetryDecodeSuccessCount;
    private static long _telemetryDecodeNullCount;
    private static long _telemetryDecodeCancelCount;
    private static long _telemetryDecodeFailureCount;
    private static long _telemetryActiveDecodeCount;
    private static long _telemetryPeakActiveDecodeCount;

    private sealed record SmallDecodedImageCacheEntry(ImageSource Image, LinkedListNode<string> LruNode, long SizeBytes);
    private readonly record struct DownloadFailure(string CacheKey, long Timestamp, TimeSpan Backoff);

    private sealed class CacheWriteLock : IDisposable
    {
        public SemaphoreSlim Semaphore { get; } = new(1, 1);

        public int ReferenceCount { get; set; }

        public void Dispose()
        {
            Semaphore.Dispose();
        }
    }

    /// <summary>
    /// Maximum cache age in days (configurable via DP).
    /// </summary>
    public int MaxCacheDays { get; set; } = ImageExCacheConstants.DefaultCacheDays;

    /// <summary>
    /// Maximum cache size in bytes (configurable via DP).
    /// </summary>
    public long MaxCacheSizeBytes { get; set; } = ImageExCacheConstants.DefaultCacheSizeBytes;

    private ImageExCacheManager()
        : this(ImageExCacheConstants.GetCacheDirectory())
    {
    }

    internal ImageExCacheManager(
        string cacheDirectory,
        HttpMessageHandler? httpMessageHandler = null,
        int maxConcurrentDownloads = 2,
        int maxConcurrentDecodes = 2,
        long maximumSourceBytes = ImageExCacheConstants.DefaultMaximumSourceBytes,
        TimeProvider? timeProvider = null,
        TimeSpan? bodyIdleTimeout = null,
        ImageExDiskCache? diskCache = null)
    {
        _bodyIdleTimeout = bodyIdleTimeout ?? ImageExCacheConstants.SourceIdleTimeout;
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_bodyIdleTimeout, TimeSpan.Zero, nameof(bodyIdleTimeout));
        _timeProvider = timeProvider ?? TimeProvider.System;
        _diskCache = diskCache ?? new ImageExDiskCache(cacheDirectory);
        _httpClient = CreateDownloadClient(httpMessageHandler);
        maxConcurrentDownloads = Math.Max(1, maxConcurrentDownloads);
        maxConcurrentDecodes = Math.Max(1, maxConcurrentDecodes);
        _downloadConcurrency = new SemaphoreSlim(maxConcurrentDownloads, maxConcurrentDownloads);
        _decodeConcurrency = new SemaphoreSlim(maxConcurrentDecodes, maxConcurrentDecodes);
        _decodePersistenceConcurrency = new SemaphoreSlim(maxConcurrentDecodes, maxConcurrentDecodes);
        _maximumSourceBytes = Math.Clamp(maximumSourceBytes, 1, int.MaxValue);
    }

    /// <summary>
    /// Result of a cache lookup, including whether the result came from disk and can skip the shimmer.
    /// </summary>
    /// <param name="Image">The loaded ImageSource, or null on failure.</param>
    /// <param name="WasCacheHit">True when the memory or disk cache supplied the result.</param>
    public record CacheResult(ImageSource? Image, bool WasCacheHit);

    internal readonly record struct ImageExCacheDiagnosticsSnapshot(
        bool IsInitialized,
        int SmallDecodedImageCacheEntries,
        long SmallDecodedImageCacheBytes,
        int InFlightDownloads,
        int CacheWriteLockCount,
        long CacheWriteLockRemovals,
        int DiskCacheEntryCount,
        long DiskCacheBytes,
        int RecentDownloadFailures,
        long ProcessDecodeSuccesses = 0);

    internal sealed record DownloadedBytes(byte[] Buffer, int Length)
    {
        public ReadOnlyMemory<byte> Memory => Buffer.AsMemory(0, Length);
    }

    private readonly record struct DownloadResult(DownloadedBytes? Bytes, string? ContentType, TimeSpan? FailureBackoff = null);

    private sealed class ImageSourceTooLargeException(long observedBytes, long maximumBytes)
        : Exception($"Image source response exceeded {maximumBytes} bytes after {observedBytes} bytes.");

    private readonly record struct DecodeDimensions(
        int TargetWidth,
        int TargetHeight,
        uint NaturalWidth,
        uint NaturalHeight);

    private sealed class SharedDownload : IDisposable
    {
        private readonly object _gate = new();
        private readonly CancellationTokenSource _cancellation = new();
        private int _waiterCount;
        private bool _cancelledForNoWaiters;

        public SharedDownload(Func<CancellationToken, Task<DownloadResult>> startDownload)
        {
            Task = startDownload(_cancellation.Token);
        }

        public Task<DownloadResult> Task { get; }

        public bool TryAddWaiter()
        {
            lock (_gate)
            {
                if (_cancelledForNoWaiters)
                {
                    return false;
                }

                _waiterCount++;
                return true;
            }
        }

        public bool ReleaseWaiterShouldCancel()
        {
            lock (_gate)
            {
                _waiterCount--;
                if (_waiterCount == 0 && !Task.IsCompleted)
                {
                    _cancelledForNoWaiters = true;
                    return true;
                }

                return false;
            }
        }

        public void Cancel()
        {
            try
            {
                _cancellation.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // Completion can dispose the shared CTS between last-waiter release and cancel.
            }
        }

        public void Dispose()
        {
            lock (_gate)
            {
                _cancellation.Dispose();
            }
        }
    }

    internal static ImageExCacheDiagnosticsSnapshot CaptureDiagnosticsSnapshot()
    {
        return s_instance.IsValueCreated
            ? s_instance.Value.CaptureDiagnosticsSnapshotCore()
            : new ImageExCacheDiagnosticsSnapshot(false, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    internal ImageExCacheDiagnosticsSnapshot CaptureInstanceDiagnosticsSnapshot()
    {
        return CaptureDiagnosticsSnapshotCore();
    }

    private ImageExCacheDiagnosticsSnapshot CaptureDiagnosticsSnapshotCore()
    {
        int smallDecodedCount;
        long smallDecodedBytes;
        lock (_smallDecodedImageCacheLock)
        {
            smallDecodedCount = _smallDecodedImageCache.Count;
            smallDecodedBytes = _smallDecodedImageCacheBytes;
        }

        int cacheWriteLockCount;
        lock (_cacheWriteLocksGate)
        {
            cacheWriteLockCount = _cacheWriteLocks.Count;
        }

        int recentDownloadFailures;
        lock (_downloadFailuresGate)
        {
            recentDownloadFailures = _recentDownloadFailures.Count;
        }

        var diskEntries = _diskCache.GetAllEntries().ToArray();
        return new ImageExCacheDiagnosticsSnapshot(
            true,
            smallDecodedCount,
            smallDecodedBytes,
            _inFlightDownloads.Count,
            cacheWriteLockCount,
            Interlocked.Read(ref _telemetryCacheWriteLockRemovalCount),
            diskEntries.Length,
            diskEntries.Sum(entry => entry.Value.SizeBytes),
            recentDownloadFailures,
            Interlocked.Read(ref _telemetryDecodeSuccessCount));
    }

    /// <summary>
    /// Gets an image from cache or downloads it, with in-flight deduplication.
    /// </summary>
    /// <param name="uri">Image URI to load.</param>
    /// <param name="decodeWidth">Decode pixel width.</param>
    /// <param name="decodeHeight">Decode pixel height.</param>
    /// <param name="decodeType">Decode pixel type.</param>
    /// <param name="token">Cancellation token.</param>
    /// <param name="dispatcherQueue">Optional dispatcher queue for UI thread marshaling.</param>
    /// <param name="dpiScale">DPI scale factor for logical decode dimensions and adaptive fallback width, clamped to 0.5 through 4.0.</param>
    /// <returns>CacheResult with the image and cache hit status.</returns>
    public async Task<CacheResult> GetOrLoadImageAsync(
        Uri uri,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        CancellationToken token,
        DispatcherQueue? dispatcherQueue = null,
        double dpiScale = 1.0,
        bool returnNullOnCancellation = false)
    {
        BeginOperation();
        try
        {
            if (token.IsCancellationRequested)
            {
                return CancelledResult(token, returnNullOnCancellation);
            }

        // Skip non-HTTP URIs. Return null so the base pipeline handles them.
        if (!uri.IsHttpUri())
            return new CacheResult(null, false);

        lock (_downloadFailuresGate)
        {
            RemoveExpiredDownloadFailures(_timeProvider.GetTimestamp());
        }

        var isSvg = uri.AbsolutePath.EndsWith(".svg", StringComparison.OrdinalIgnoreCase);
        var cacheKey = ImageExDiskCache.ComputeSourceCacheKey(uri);
        if (TryGetSmallDecodedImage(uri, decodeWidth, decodeHeight, decodeType, isSvg, dpiScale, out var cachedSmallImage))
        {
            RecordCacheHit(uri, payloadBytes: 0, decodeWidth, decodeHeight, decodeType);
            return new CacheResult(cachedSmallImage, WasCacheHit: true);
        }

        RecordImageRequest(uri, decodeWidth, decodeHeight, decodeType);

        await _diskCache.EnsureMetadataLoadedAsync().ConfigureAwait(false);

        // Try the local cache.
        if (_diskCache.TryGetEntry(cacheKey, out var entry) && entry != null)
        {
            var cached = await TryLoadDiskEntryAsync(cacheKey, uri, entry, decodeWidth, decodeHeight,
                decodeType, dispatcherQueue, dpiScale, token, returnNullOnCancellation).ConfigureAwait(false);
            if (cached != null)
            {
                return new CacheResult(cached, WasCacheHit: true);
            }
            if (token.IsCancellationRequested)
            {
                return CancelledResult(token, returnNullOnCancellation);
            }
        }

        // 2. Download with in-flight deduplication
        if (IsRecentDownloadFailure(cacheKey))
        {
            return new CacheResult(null, false);
        }

        RecordCacheMiss(uri, decodeWidth, decodeHeight, decodeType);
        var result = await AwaitSharedDownloadAsync(cacheKey, uri, token, returnNullOnCancellation).ConfigureAwait(false);

        if (result.Bytes == null || token.IsCancellationRequested)
        {
            if (!token.IsCancellationRequested && result.FailureBackoff is { } backoff)
            {
                RememberDownloadFailure(cacheKey, backoff);
            }

            return new CacheResult(null, false);
        }

        ForgetDownloadFailure(cacheKey);

        // Detect SVG from content-type if URL didn't have .svg extension
        var detectedSvg = isSvg || string.Equals(result.ContentType, "image/svg+xml", StringComparison.OrdinalIgnoreCase);
        var extension = ImageExDiskCache.GetExtension(uri, result.ContentType, detectedSvg);
        var newFilePath = _diskCache.GetFilePath(cacheKey, extension);

        if (token.IsCancellationRequested)
        {
            return CancelledResult(token, returnNullOnCancellation);
        }

        ImageSource? loadedImage;
        // Bound decoded images retained behind slow writes. Excess loads keep disk-first order.
        var overlap = _decodePersistenceConcurrency.Wait(0);
        try
        {
            // Separate readers of immutable downloaded bytes can persist and decode together.
            var persistence = PersistAsync();
            var decode = overlap
                ? LoadFromBytesAsync(result.Bytes, detectedSvg, decodeWidth, decodeHeight, decodeType, dispatcherQueue, dpiScale, token, returnNullOnCancellation)
                : null;
            if (decode != null)
            {
                // Drain both branches, then preserve disk cancellation precedence over decode failures.
                await Task.WhenAll(persistence, decode).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            if (!await persistence.ConfigureAwait(false))
            {
                return new CacheResult(null, false);
            }
            if (token.IsCancellationRequested)
            {
                return CancelledResult(token, returnNullOnCancellation);
            }
            loadedImage = await (decode ?? LoadFromBytesAsync(result.Bytes, detectedSvg, decodeWidth, decodeHeight, decodeType, dispatcherQueue, dpiScale, token, returnNullOnCancellation)).ConfigureAwait(false);
        }
        finally
        {
            if (overlap) _decodePersistenceConcurrency.Release();
        }
        if (loadedImage != null)
        {
            await StoreSmallDecodedImageAsync(
                uri,
                decodeWidth,
                decodeHeight,
                decodeType,
                detectedSvg,
                dpiScale,
                loadedImage,
                dispatcherQueue).ConfigureAwait(false);
        }
        else if (!token.IsCancellationRequested)
        {
            RememberDownloadFailure(cacheKey);
        }

            return new CacheResult(loadedImage, WasCacheHit: false);

        async Task<bool> PersistAsync()
        {
            try
            {
                await SaveDownloadedFileAsync(cacheKey, uri, newFilePath, extension, result.Bytes.Memory, token, returnNullOnCancellation).ConfigureAwait(false);
                await EnforceCleanupIfNeededAsync().ConfigureAwait(false);
                return true;
            }
            catch (OperationCanceledException) when (!returnNullOnCancellation)
            {
                throw;
            }
            catch (OperationCanceledException)
            {
                return false;
            }
            catch
            {
                // Disk failures do not prevent displaying the downloaded image.
                return true;
            }
        }
        }
        finally
        {
            EndOperation();
        }
    }

    internal async Task<Size?> GetCachedNaturalSizeAsync(ImageRequest request, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        BeginOperation();
        try
        {
            await _diskCache.EnsureMetadataLoadedAsync().ConfigureAwait(false);
            foreach (var candidate in request.Candidates)
            {
                token.ThrowIfCancellationRequested();
                var key = ImageExDiskCache.ComputeSourceCacheKey(candidate.Uri);
                if (candidate.Mode == ImageRequestMode.Original) key = "original-" + key;
                if (!_diskCache.TryGetEntry(key, out var entry) || entry is null ||
                    (DateTimeOffset.UtcNow - entry.DownloadedUtc).TotalDays >= MaxCacheDays)
                    continue;
                if (entry.Extension == ".svg") return null;

                try
                {
                    using var file = File.Open(_diskCache.GetFilePath(key, entry.Extension), FileMode.Open,
                        FileAccess.Read, FileShare.Read | FileShare.Delete);
                    using var stream = file.AsRandomAccessStream();
                    var raster = await CreateRasterDecoderAsync(stream, 0, 0, DecodePixelType.Physical, 1,
                        token, returnNullOnCancellation: false).ConfigureAwait(false);
                    if (raster is { } image)
                        return new Size(image.Dimensions.NaturalWidth, image.Dimensions.NaturalHeight);
                }
                catch (Exception error) when (error is IOException or UnauthorizedAccessException)
                {
                    Debug.WriteLine($"[ImageExCache] Cached image unavailable: {error.GetType().Name}");
                }
            }

            return null;
        }
        finally
        {
            EndOperation();
        }
    }

    private async Task<ImageSource?> TryLoadDiskEntryAsync(
        string key, Uri uri, CacheEntry entry, int decodeWidth, int decodeHeight,
        DecodePixelType decodeType, DispatcherQueue? dispatcherQueue, double dpiScale,
        CancellationToken token, bool returnNullOnCancellation, ImageRequestMode mode = ImageRequestMode.Cached)
    {
        var path = _diskCache.GetFilePath(key, entry.Extension);
        if ((DateTimeOffset.UtcNow - entry.DownloadedUtc).TotalDays < MaxCacheDays && File.Exists(path))
        {
            var isSvg = entry.Extension == ".svg";
            var image = await LoadFromFileAsync(path, isSvg, decodeWidth, decodeHeight, decodeType,
                dispatcherQueue, dpiScale, token, returnNullOnCancellation).ConfigureAwait(false);
            if (image != null)
            {
                await StoreSmallDecodedImageAsync(uri, decodeWidth, decodeHeight, decodeType,
                    isSvg, dpiScale, image, dispatcherQueue, mode).ConfigureAwait(false);
                _diskCache.UpdateAccessTime(key);
                RecordCacheHit(uri, entry.SizeBytes, decodeWidth, decodeHeight, decodeType);
                ForgetDownloadFailure(key);
                return image;
            }
            if (token.IsCancellationRequested)
            {
                return null;
            }
        }

        RemoveCacheEntryIfDeleted(key, path);
        return null;
    }

    private void BeginOperation()
    {
        lock (_lifetimeGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _activeOperations++;
        }
    }

    private void EndOperation()
    {
        TaskCompletionSource? operationsDrained = null;
        lock (_lifetimeGate)
        {
            _activeOperations--;
            if (_disposed && _activeOperations == 0)
            {
                operationsDrained = _operationsDrained;
            }
        }

        operationsDrained?.TrySetResult();
    }

    private bool TryGetSmallDecodedImage(
        Uri uri,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        bool isSvg,
        double dpiScale,
        out ImageSource? image, ImageRequestMode mode = ImageRequestMode.Cached)
    {
        image = null;
        if (isSvg || (decodeWidth <= 0 && decodeHeight <= 0))
        {
            return false;
        }

        var cacheKey = ComputeDecodedImageCacheKey(uri, decodeWidth, decodeHeight, decodeType, isSvg, dpiScale, mode);
        lock (_smallDecodedImageCacheLock)
        {
            if (!_smallDecodedImageCache.TryGetValue(cacheKey, out var entry))
            {
                return false;
            }

            _smallDecodedImageCacheLru.Remove(entry.LruNode);
            _smallDecodedImageCacheLru.AddLast(entry.LruNode);
            image = entry.Image;
            return true;
        }
    }

    private async Task StoreSmallDecodedImageAsync(
        Uri uri,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        bool isSvg,
        double dpiScale,
        ImageSource image,
        DispatcherQueue? dispatcherQueue, ImageRequestMode mode = ImageRequestMode.Cached)
    {
        if (isSvg)
        {
            return;
        }

        var resolvedDimensions = await RunOnDispatcherAsync<int[]>(dispatcherQueue, () =>
            // Animation retains compressed bytes and frames outside the single-frame cache budget.
            image is not BitmapImage { IsAnimatedBitmap: true }
                && image is BitmapSource { PixelWidth: > 0, PixelHeight: > 0 } bitmapSource
                ? new[] { bitmapSource.PixelWidth, bitmapSource.PixelHeight }
                : null).ConfigureAwait(false);
        if (resolvedDimensions is null
            || !TryEstimateDecodedImageCacheBytes(
                resolvedDimensions[0],
                resolvedDimensions[1],
                isSvg,
                out var sizeBytes))
        {
            return;
        }

        var cacheKey = ComputeDecodedImageCacheKey(uri, decodeWidth, decodeHeight, decodeType, isSvg, dpiScale, mode);
        lock (_smallDecodedImageCacheLock)
        {
            if (_smallDecodedImageCache.TryGetValue(cacheKey, out var existing))
            {
                _smallDecodedImageCacheLru.Remove(existing.LruNode);
                _smallDecodedImageCache.Remove(cacheKey);
                _smallDecodedImageCacheBytes -= existing.SizeBytes;
            }

            var node = _smallDecodedImageCacheLru.AddLast(cacheKey);
            _smallDecodedImageCache[cacheKey] = new SmallDecodedImageCacheEntry(image, node, sizeBytes);
            _smallDecodedImageCacheBytes += sizeBytes;

            while (_smallDecodedImageCache.Count > MaxSmallDecodedImageCacheEntries ||
                _smallDecodedImageCacheBytes > MaxSmallDecodedImageCacheBytes)
            {
                var first = _smallDecodedImageCacheLru.First;
                if (first == null)
                {
                    break;
                }

                _smallDecodedImageCacheLru.RemoveFirst();
                if (_smallDecodedImageCache.Remove(first.Value, out var removed))
                {
                    _smallDecodedImageCacheBytes -= removed.SizeBytes;
                }
            }
        }
    }

    internal static bool TryEstimateDecodedImageCacheBytes(
        int resolvedWidth,
        int resolvedHeight,
        bool isSvg,
        out long sizeBytes)
    {
        sizeBytes = 0;
        if (isSvg || resolvedWidth <= 0 || resolvedHeight <= 0)
        {
            return false;
        }

        sizeBytes = (long)resolvedWidth * resolvedHeight * 4;
        if (resolvedWidth > MaxSmallDecodedImageCacheDimension ||
            resolvedHeight > MaxSmallDecodedImageCacheDimension)
        {
            return false;
        }

        return sizeBytes <= MaxSmallDecodedImageCacheEntryBytes;
    }

    private static string ComputeDecodedImageCacheKey(
        Uri uri,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        bool isSvg,
        double dpiScale, ImageRequestMode mode)
    {
        var dpiBucket = (int)Math.Round(Math.Clamp(dpiScale, 0.5, 4.0) * 100);
        return $"{mode}:{ImageExDiskCache.ComputeCacheKey(uri, decodeWidth, decodeHeight, decodeType, isSvg)}:{dpiBucket}";
    }

    private static CacheResult CancelledResult(CancellationToken token, bool returnNullOnCancellation)
    {
        if (returnNullOnCancellation)
        {
            return new CacheResult(null, false);
        }

        token.ThrowIfCancellationRequested();
        return new CacheResult(null, false);
    }

    private async Task<DownloadResult> AwaitSharedDownloadAsync(
        string cacheKey,
        Uri uri,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        while (true)
        {
            var lazyDownload = _inFlightDownloads.GetOrAdd(cacheKey, _ => CreateSharedDownloadLazy(cacheKey, uri));
            var sharedDownload = lazyDownload.Value;

            if (!sharedDownload.TryAddWaiter())
            {
                RemoveSharedDownload(cacheKey, lazyDownload);
                continue;
            }

            try
            {
                return await sharedDownload.Task.WaitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (returnNullOnCancellation)
            {
                return new DownloadResult(null, null);
            }
            finally
            {
                if (sharedDownload.ReleaseWaiterShouldCancel())
                {
                    RemoveSharedDownload(cacheKey, lazyDownload);
                    sharedDownload.Cancel();
                }
            }
        }
    }

    private bool IsRecentDownloadFailure(string cacheKey)
    {
        lock (_downloadFailuresGate)
        {
            RemoveExpiredDownloadFailures(_timeProvider.GetTimestamp());
            return _recentDownloadFailures.ContainsKey(cacheKey);
        }
    }

    private void RememberDownloadFailure(string cacheKey, TimeSpan? backoff = null)
    {
        lock (_downloadFailuresGate)
        {
            var now = _timeProvider.GetTimestamp();
            RemoveExpiredDownloadFailures(now);
            if (_recentDownloadFailures.Remove(cacheKey, out var existing))
            {
                _downloadFailureOrder.Remove(existing);
            }

            if (_recentDownloadFailures.Count == MaxRecentDownloadFailures)
            {
                RemoveOldestDownloadFailure();
            }

            _recentDownloadFailures.Add(
                cacheKey,
                _downloadFailureOrder.AddLast(new DownloadFailure(cacheKey, now, backoff ?? DownloadFailureBackoff)));
        }
    }

    private void ForgetDownloadFailure(string cacheKey)
    {
        lock (_downloadFailuresGate)
        {
            if (_recentDownloadFailures.Remove(cacheKey, out var existing))
            {
                _downloadFailureOrder.Remove(existing);
            }
        }
    }

    // Mixed backoffs can expire out of insertion order. The gate protects both bounded indexes.
    private void RemoveExpiredDownloadFailures(long now)
    {
        var node = _downloadFailureOrder.First;
        while (node != null)
        {
            var next = node.Next;
            if (_timeProvider.GetElapsedTime(node.Value.Timestamp, now) >= node.Value.Backoff)
            {
                _recentDownloadFailures.Remove(node.Value.CacheKey);
                _downloadFailureOrder.Remove(node);
            }
            node = next;
        }
    }

    private void RemoveOldestDownloadFailure()
    {
        var oldest = _downloadFailureOrder.First!;
        _recentDownloadFailures.Remove(oldest.Value.CacheKey);
        _downloadFailureOrder.RemoveFirst();
    }

    private Lazy<SharedDownload> CreateSharedDownloadLazy(string cacheKey, Uri uri)
    {
        Lazy<SharedDownload>? lazyDownload = null;
        lazyDownload = new Lazy<SharedDownload>(
            () => StartSharedDownload(cacheKey, uri, lazyDownload),
            LazyThreadSafetyMode.ExecutionAndPublication);
        return lazyDownload;
    }

    private SharedDownload StartSharedDownload(string cacheKey, Uri uri, Lazy<SharedDownload>? lazyDownload)
    {
        lock (_lifetimeGate)
        {
            // The accepted caller keeps disposal open while its child download is registered.
            _activeOperations++;
        }

        var sharedDownload = new SharedDownload(token => DownloadAsync(uri, token));
        _ = sharedDownload.Task.ContinueWith(
            static (completed, state) =>
            {
                var (manager, key, lazy, shared) =
                    ((ImageExCacheManager Manager, string Key, Lazy<SharedDownload>? Lazy, SharedDownload Shared))state!;
                try
                {
                    // Every waiter can leave before a failed transport finishes.
                    _ = completed.Exception;
                    if (lazy != null)
                    {
                        manager.RemoveSharedDownload(key, lazy);
                    }

                    shared.Dispose();
                }
                finally
                {
                    manager.EndOperation();
                }
            },
            (Manager: this, Key: cacheKey, Lazy: lazyDownload, Shared: sharedDownload),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        return sharedDownload;
    }

    private void RemoveSharedDownload(string cacheKey, Lazy<SharedDownload> lazyDownload)
    {
        ((ICollection<KeyValuePair<string, Lazy<SharedDownload>>>)_inFlightDownloads)
            .Remove(new KeyValuePair<string, Lazy<SharedDownload>>(cacheKey, lazyDownload));
    }

    private async Task<DownloadResult> DownloadAsync(Uri uri, CancellationToken token)
    {
        const int maxAttempts = 3;
        const int baseDelayMs = 200;

        for (int attempt = 0; attempt < maxAttempts; attempt++)
        {
            try
            {
                await _downloadConcurrency.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    if (attempt == 0) RecordDownloadStarted(uri);
                    using var response = await _httpClient.GetAsync(
                        uri,
                        HttpCompletionOption.ResponseHeadersRead,
                        token).ConfigureAwait(false);
                    response.EnsureSuccessStatusCode();
                    var contentType = response.Content.Headers.ContentType?.MediaType;
                    var bytes = await ReadBoundedContentAsync(response.Content, token).ConfigureAwait(false);
                    RecordDownloadCompleted(uri, bytes.Length);
                    return new DownloadResult(bytes, contentType);
                }
                finally
                {
                    _downloadConcurrency.Release();
                }
            }
            catch (ImageSourceTooLargeException ex)
            {
                Debug.WriteLine($"[ImageExCache] Rejected oversized image source {uri.Host}: {ex.Message}");
                RecordDownloadFailed(uri);
                return new DownloadResult(null, null, DownloadFailureBackoff);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (IsTransientDownloadError(ex))
            {
                if (attempt == maxAttempts - 1)
                {
                    RecordDownloadFailed(uri);
                    return new DownloadResult(null, null, TransientDownloadFailureBackoff);
                }
                var delayMs = baseDelayMs * (1 << attempt);
                await Task.Delay(delayMs, token).ConfigureAwait(false);
            }
            catch
            {
                RecordDownloadFailed(uri);
                return new DownloadResult(null, null, DownloadFailureBackoff);
            }
        }

        RecordDownloadFailed(uri);
        return new DownloadResult(null, null);
    }

    internal async Task<DownloadedBytes> ReadBoundedContentAsync(
        HttpContent content,
        CancellationToken token)
    {
        var declaredLength = content.Headers.ContentLength;
        if (declaredLength > _maximumSourceBytes)
        {
            throw new ImageSourceTooLargeException(declaredLength.Value, _maximumSourceBytes);
        }

        var initialCapacity = declaredLength is > 0
            ? checked((int)declaredLength.Value)
            : (int)Math.Min(64 * 1024, _maximumSourceBytes);
        // Response headers use the client timeout. Stream acquisition and each pending read use the idle timeout.
        using var source = await OpenSourceStreamAsync(content, _bodyIdleTimeout, token).ConfigureAwait(false);
        using var destination = new MemoryStream(initialCapacity);
        var copyBuffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            while (true)
            {
                var remaining = _maximumSourceBytes - destination.Length;
                var requestedBytes = (int)Math.Min(copyBuffer.Length, remaining + 1);
                var read = await ReadSourceAsync(
                    source, copyBuffer.AsMemory(0, requestedBytes), _bodyIdleTimeout, token).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                if (read > remaining)
                {
                    throw new ImageSourceTooLargeException(destination.Length + read, _maximumSourceBytes);
                }

                var requiredCapacity = checked((int)(destination.Length + read));
                if (destination.Capacity < requiredCapacity)
                {
                    var doubledCapacity = Math.Max(1L, destination.Capacity) * 2;
                    destination.Capacity = checked((int)Math.Min(
                        _maximumSourceBytes,
                        Math.Max(requiredCapacity, doubledCapacity)));
                }

                destination.Write(copyBuffer, 0, read);
            }

            if (!destination.TryGetBuffer(out var segment) || segment.Array is null)
            {
                throw new InvalidOperationException("Image source buffer was not accessible.");
            }

            return new DownloadedBytes(segment.Array, checked((int)destination.Length));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(copyBuffer);
        }
    }

    private void RemoveCacheEntryIfDeleted(string cacheKey, string filePath)
    {
        if (_diskCache.TryDeleteFile(filePath))
        {
            _diskCache.RemoveEntry(cacheKey);
        }
    }

    private async Task SaveDownloadedFileAsync(
        string cacheKey,
        Uri uri,
        string filePath,
        string extension,
        ReadOnlyMemory<byte> bytes,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        var waitStopwatch = Stopwatch.StartNew();
        var writeLock = RentCacheWriteLock(cacheKey);
        var entered = false;

        try
        {
            await writeLock.Semaphore.WaitAsync(returnNullOnCancellation ? CancellationToken.None : token).ConfigureAwait(false);
            entered = true;
            waitStopwatch.Stop();
            RecordCacheWriteStarted(bytes.Length, waitStopwatch.Elapsed);

            if (_diskCache.TryGetEntry(cacheKey, out var existingEntry) && existingEntry != null)
            {
                var existingPath = _diskCache.GetFilePath(cacheKey, existingEntry.Extension);
                if (File.Exists(existingPath))
                {
                    RecordCacheWriteCompleted(bytes.Length, skipped: true);
                    return;
                }
            }

            await _diskCache.WriteFileAsync(filePath, bytes,
                returnNullOnCancellation ? CancellationToken.None : token).ConfigureAwait(false);

            _diskCache.AddOrUpdateEntry(cacheKey, new CacheEntry
            {
                Url = uri.OriginalString,
                Extension = extension,
                DownloadedUtc = DateTimeOffset.UtcNow,
                LastAccessUtc = DateTimeOffset.UtcNow,
                SizeBytes = bytes.Length
            });

            RecordCacheWriteCompleted(bytes.Length, skipped: false);
        }
        finally
        {
            if (entered)
            {
                writeLock.Semaphore.Release();
                RecordCacheWriteEnded();
            }

            ReleaseCacheWriteLock(cacheKey, writeLock);
        }
    }

    private CacheWriteLock RentCacheWriteLock(string cacheKey)
    {
        lock (_cacheWriteLocksGate)
        {
            if (!_cacheWriteLocks.TryGetValue(cacheKey, out var writeLock))
            {
                writeLock = new CacheWriteLock();
                _cacheWriteLocks[cacheKey] = writeLock;
            }

            writeLock.ReferenceCount++;
            return writeLock;
        }
    }

    private void ReleaseCacheWriteLock(string cacheKey, CacheWriteLock writeLock)
    {
        var shouldDispose = false;
        lock (_cacheWriteLocksGate)
        {
            writeLock.ReferenceCount--;
            if (writeLock.ReferenceCount == 0
                && _cacheWriteLocks.TryGetValue(cacheKey, out var current)
                && ReferenceEquals(current, writeLock))
            {
                _cacheWriteLocks.Remove(cacheKey);
                shouldDispose = true;
            }
        }

        if (shouldDispose)
        {
            writeLock.Dispose();
            RecordCacheWriteLockRemoved();
        }
    }

    private static bool IsTransientError(HttpRequestException ex)
    {
        if (ex.HttpRequestError == HttpRequestError.SecureConnectionError) return false;

        var statusCode = ex.StatusCode;
        if (statusCode == null) return true; // Network errors without status code

        return statusCode is System.Net.HttpStatusCode.RequestTimeout or System.Net.HttpStatusCode.TooManyRequests
            || (int)statusCode >= 500 && (int)statusCode <= 599;
    }

    private static bool IsTransientDownloadError(Exception error) =>
        error is HttpRequestException requestError && IsTransientError(requestError)
        || error is OperationCanceledException;

    private async Task<ImageSource?> LoadFromFileAsync(
        string filePath,
        bool isSvg,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        DispatcherQueue? dispatcherQueue = null,
        double dpiScale = 1.0,
        CancellationToken token = default,
        bool returnNullOnCancellation = false)
    {
        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        try
        {
            var fileInfo = new FileInfo(filePath);
            if (!fileInfo.Exists || fileInfo.Length == 0)
            {
                return null;
            }

            try
            {
                await _decodeConcurrency.WaitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (returnNullOnCancellation)
            {
                RecordDecodeCanceled("file-wait");
                return null;
            }

            try
            {
                RecordDecodeStarted("file", fileInfo.Length, decodeWidth, decodeHeight, decodeType, isSvg);
                if (token.IsCancellationRequested)
                {
                    if (returnNullOnCancellation)
                    {
                        return null;
                    }

                    token.ThrowIfCancellationRequested();
                }

                using var fileStream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, bufferSize: 4096, FileOptions.SequentialScan);
                var image = await LoadFromStreamAsync(fileStream, isSvg, decodeWidth, decodeHeight, decodeType, dispatcherQueue, dpiScale, token, returnNullOnCancellation).ConfigureAwait(false);
                RecordDecodeCompleted("file", image != null);
                return image;
            }
            finally
            {
                _decodeConcurrency.Release();
                RecordDecodeEnded();
            }
        }
        catch (OperationCanceledException) when (!returnNullOnCancellation)
        {
            RecordDecodeCanceled("file");
            throw;
        }
        catch (OperationCanceledException)
        {
            RecordDecodeCanceled("file");
            return null;
        }
        catch (Exception ex)
        {
            RecordDecodeFailed("file", ex);
            Debug.WriteLine($"[ImageExCache] Failed to decode cached file {filePath}: {ex.Message}");
            return null;
        }
    }

    private async Task<ImageSource?> LoadFromBytesAsync(
        DownloadedBytes bytes,
        bool isSvg,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        DispatcherQueue? dispatcherQueue = null,
        double dpiScale = 1.0,
        CancellationToken token = default,
        bool returnNullOnCancellation = false)
    {
        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        try
        {
            await _decodeConcurrency.WaitAsync(token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (returnNullOnCancellation)
        {
            RecordDecodeCanceled("bytes-wait");
            return null;
        }

        try
        {
            RecordDecodeStarted("bytes", bytes.Length, decodeWidth, decodeHeight, decodeType, isSvg);
            using var memoryStream = new MemoryStream(
                bytes.Buffer,
                0,
                bytes.Length,
                writable: false,
                publiclyVisible: true);
            var image = await LoadFromStreamAsync(memoryStream, isSvg, decodeWidth, decodeHeight, decodeType, dispatcherQueue, dpiScale, token, returnNullOnCancellation).ConfigureAwait(false);
            RecordDecodeCompleted("bytes", image != null);
            return image;
        }
        finally
        {
            _decodeConcurrency.Release();
            RecordDecodeEnded();
        }
    }

    private static async Task<ImageSource?> LoadFromStreamAsync(
        Stream stream,
        bool isSvg,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        DispatcherQueue? dispatcherQueue,
        double dpiScale,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        if (isSvg)
        {
            var naturalSize = SvgNaturalSize.Read(stream);
            using var svgStream = stream.AsRandomAccessStream();
            return await LoadSvgImageOnDispatcherAsync(svgStream, naturalSize, dispatcherQueue, token, returnNullOnCancellation).ConfigureAwait(false);
        }

        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        using var bitmapStream = stream.AsRandomAccessStream();
        var raster = await CreateRasterDecoderAsync(bitmapStream, decodeWidth, decodeHeight, decodeType, dpiScale, token, returnNullOnCancellation).ConfigureAwait(false);
        if (raster == null)
        {
            return null;
        }

        if (CanDecodeToWriteableBitmap(raster.Value.Dimensions))
        {
            var decodedBitmap = await CreatePrescaledBitmapAsync(
                raster.Value.Decoder,
                bitmapStream,
                raster.Value.Dimensions,
                dispatcherQueue,
                token,
                returnNullOnCancellation);
            if (decodedBitmap == null)
            {
                return null;
            }

            return decodedBitmap;
        }

        return null;
    }

    private static bool CanDecodeToWriteableBitmap(DecodeDimensions dimensions)
    {
        // Avoid BitmapImage retaining a stream adapter beyond SetSourceAsync.
        return dimensions.TargetWidth > 0 &&
            dimensions.TargetHeight > 0 &&
            dimensions.NaturalWidth > 0 &&
            dimensions.NaturalHeight > 0;
    }

    private static async Task<(BitmapDecoder Decoder, DecodeDimensions Dimensions)?> CreateRasterDecoderAsync(
        IRandomAccessStream stream,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        double dpiScale,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        try
        {
            var decoder = await BitmapDecoder.CreateAsync(stream).AsTask(token).ConfigureAwait(false);
            var naturalWidth = decoder.OrientedPixelWidth;
            var naturalHeight = decoder.OrientedPixelHeight;
            if (naturalWidth <= 0 || naturalHeight <= 0)
            {
                Debug.WriteLine("[ImageExCache] Failed to read natural image size for prescale.");
                return null;
            }

            var (targetWidth, targetHeight) = ResolveRasterDecodeSize(
                naturalWidth, naturalHeight, decodeWidth, decodeHeight, decodeType, dpiScale);
            return (decoder, new DecodeDimensions(targetWidth, targetHeight, naturalWidth, naturalHeight));
        }
        catch (OperationCanceledException) when (returnNullOnCancellation)
        {
            return null;
        }
        catch (OperationCanceledException)
        {
            token.ThrowIfCancellationRequested();
            throw;
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"[ImageExCache] Failed to resolve prescale dimensions: {ex.Message}");
            return null;
        }
    }

    internal static (int Width, int Height) ResolveRasterDecodeSize(
        uint naturalWidth,
        uint naturalHeight,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        double dpiScale)
    {
        ArgumentOutOfRangeException.ThrowIfZero(naturalWidth);
        ArgumentOutOfRangeException.ThrowIfZero(naturalHeight);

        double targetWidth = decodeWidth;
        double targetHeight = decodeHeight;
        if (targetWidth <= 0 && targetHeight <= 0)
        {
            targetWidth = ResolveFallbackDecodeWidth(dpiScale);
        }
        else if (decodeType == DecodePixelType.Logical)
        {
            if (double.IsNaN(dpiScale))
            {
                throw new ArgumentOutOfRangeException(nameof(dpiScale));
            }

            var scale = Math.Clamp(dpiScale, 0.5, 4.0);
            if (targetWidth > 0)
            {
                targetWidth = Math.Max(1, Math.Round(targetWidth * scale));
            }

            if (targetHeight > 0)
            {
                targetHeight = Math.Max(1, Math.Round(targetHeight * scale));
            }
        }

        if (targetWidth <= 0)
        {
            targetWidth = Math.Max(1, Math.Round(targetHeight * (naturalWidth / (double)naturalHeight)));
        }
        else if (targetHeight <= 0)
        {
            targetHeight = Math.Max(1, Math.Round(targetWidth * (naturalHeight / (double)naturalWidth)));
        }

        // Never enlarge past the source. One scale keeps the requested aspect ratio.
        var naturalScale = Math.Min(1, Math.Min(naturalWidth / targetWidth, naturalHeight / targetHeight));
        if (naturalScale < 1)
        {
            targetWidth = Math.Min(naturalWidth, Math.Max(1, Math.Round(targetWidth * naturalScale)));
            targetHeight = Math.Min(naturalHeight, Math.Max(1, Math.Round(targetHeight * naturalScale)));
        }

        if (targetWidth * targetHeight > MaxRasterDecodePixels)
        {
            var scale = Math.Sqrt(MaxRasterDecodePixels / (targetWidth * targetHeight));
            targetWidth = Math.Max(1, Math.Floor(targetWidth * scale));
            targetHeight = Math.Max(1, Math.Floor(targetHeight * scale));
        }

        // The one-pixel minimum can exceed the area budget for extreme aspect ratios.
        var width = (int)Math.Min(targetWidth, MaxRasterDecodePixels);
        var height = (int)Math.Min(targetHeight, MaxRasterDecodePixels);
        if ((long)width * height > MaxRasterDecodePixels)
        {
            if (width >= height)
            {
                width = MaxRasterDecodePixels / height;
            }
            else
            {
                height = MaxRasterDecodePixels / width;
            }
        }

        return (width, height);
    }

    private static async Task<ImageSource?> CreatePrescaledBitmapAsync(
        BitmapDecoder decoder,
        IRandomAccessStream sourceStream,
        DecodeDimensions dimensions,
        DispatcherQueue? dispatcherQueue,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        if (token.IsCancellationRequested)
        {
            if (returnNullOnCancellation)
            {
                return null;
            }

            token.ThrowIfCancellationRequested();
        }

        var stage = "start";
        try
        {
            stage = "validate-target";
            if (dimensions.TargetWidth <= 0 ||
                dimensions.TargetHeight <= 0 ||
                (long)dimensions.TargetWidth * dimensions.TargetHeight > MaxRasterDecodePixels)
            {
                Debug.WriteLine("[ImageExCache] Raster target exceeds the pixel budget or has invalid dimensions.");
                return null;
            }

            var expectedBytes = checked(dimensions.TargetWidth * dimensions.TargetHeight * 4);
            if (decoder.DecoderInformation.CodecId == BitmapDecoder.GifDecoderId && decoder.FrameCount > 1)
            {
                return await CreateAnimatedBitmapAsync(sourceStream, dimensions, dispatcherQueue, token)
                    .ConfigureAwait(false);
            }
            var sourceWidth = decoder.PixelWidth;
            var sourceHeight = decoder.PixelHeight;
            var orientationSwapsAxes = sourceWidth > 0 &&
                sourceHeight > 0 &&
                (sourceWidth != dimensions.NaturalWidth || sourceHeight != dimensions.NaturalHeight);

            var transformWidth = dimensions.TargetWidth;
            var transformHeight = dimensions.TargetHeight;
            if (orientationSwapsAxes)
            {
                (transformWidth, transformHeight) = (transformHeight, transformWidth);
            }

            var transform = new BitmapTransform
            {
                ScaledWidth = (uint)transformWidth,
                ScaledHeight = (uint)transformHeight,
                InterpolationMode = BitmapInterpolationMode.Fant
            };

            stage = "get-pixel-data";
            var pixelData = await decoder.GetPixelDataAsync(
                BitmapPixelFormat.Bgra8,
                BitmapAlphaMode.Premultiplied,
                transform,
                ExifOrientationMode.RespectExifOrientation,
                ColorManagementMode.DoNotColorManage).AsTask(token).ConfigureAwait(false);

            var pixels = pixelData.DetachPixelData();
            if (pixels.Length != expectedBytes)
            {
                Debug.WriteLine(
                    "[ImageExCache] Prescale pixel size mismatch: " +
                    $"expected={expectedBytes} actual={pixels.Length} " +
                    $"target={dimensions.TargetWidth}x{dimensions.TargetHeight} " +
                    $"transform={transformWidth}x{transformHeight}");
                return null;
            }

            if (token.IsCancellationRequested)
            {
                if (returnNullOnCancellation)
                {
                    return null;
                }

                token.ThrowIfCancellationRequested();
            }

            stage = "writeable-bitmap";
            return await CreateWriteableBitmapOnDispatcherAsync(
                dispatcherQueue,
                dimensions,
                pixels,
                token,
                returnNullOnCancellation).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (returnNullOnCancellation)
        {
            return null;
        }
        catch (OperationCanceledException)
        {
            token.ThrowIfCancellationRequested();
            throw;
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"[ImageExCache] Failed to prescale image stream at {stage}: {ex.GetType().Name} HResult=0x{ex.HResult:X8}: {ex.Message}");
            return null;
        }
    }

    private static Task<ImageSource?> LoadSvgImageOnDispatcherAsync(
        IRandomAccessStream svgStream,
        Size naturalSize,
        DispatcherQueue? dispatcherQueue,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        return RunOnDispatcherAsync<ImageSource?>(dispatcherQueue, async () =>
        {
            if (token.IsCancellationRequested)
            {
                if (returnNullOnCancellation)
                {
                    return null;
                }

                token.ThrowIfCancellationRequested();
            }

            var svg = new SvgImageSource();
            try
            {
                var status = await svg.SetSourceAsync(svgStream);
                if (status != SvgImageSourceLoadStatus.Success)
                {
                    return null;
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception error)
            {
                Debug.WriteLine($"[ImageExCache] SVG decode failed: {error.Message}");
                return null;
            }
            ImageExSourceMetadata.RegisterDecodedSource(svg, naturalSize);
            return svg;
        });
    }

    private static Task<ImageSource?> CreateWriteableBitmapOnDispatcherAsync(
        DispatcherQueue? dispatcherQueue,
        DecodeDimensions dimensions,
        byte[] pixels,
        CancellationToken token,
        bool returnNullOnCancellation)
    {
        return RunOnDispatcherAsync<ImageSource?>(dispatcherQueue, () =>
        {
            if (token.IsCancellationRequested)
            {
                if (returnNullOnCancellation)
                {
                    return null;
                }

                token.ThrowIfCancellationRequested();
            }

            var bitmap = new WriteableBitmap(dimensions.TargetWidth, dimensions.TargetHeight);
            using (var pixelBufferStream = bitmap.PixelBuffer.AsStream())
            {
                pixelBufferStream.Write(pixels, 0, pixels.Length);
            }

            bitmap.Invalidate();
            ImageExSourceMetadata.RegisterDecodedSource(bitmap, new Size(dimensions.NaturalWidth, dimensions.NaturalHeight));
            return bitmap;
        });
    }

    private static int ResolveFallbackDecodeWidth(double dpiScale)
    {
        if (double.IsNaN(dpiScale))
        {
            throw new ArgumentOutOfRangeException(nameof(dpiScale));
        }

        // Clamp the DPI scale to 0.5x through 4.0x to prevent extreme decode sizes.
        var clampedDpiScale = Math.Clamp(dpiScale, 0.5, 4.0);
        return (int)Math.Round(400 * clampedDpiScale);
    }

    private static Task<T?> RunOnDispatcherAsync<T>(DispatcherQueue? dispatcherQueue, Func<T?> factory)
    {
        if (dispatcherQueue == null)
        {
            Debug.WriteLine("[ImageExCache] UI image creation skipped because dispatcher is unavailable.");
            return Task.FromResult<T?>(default);
        }

        if (dispatcherQueue.HasThreadAccess)
        {
            return SafeFactoryCall(factory);
        }

        var tcs = new TaskCompletionSource<T?>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!dispatcherQueue.TryEnqueue(() =>
            {
                try
                {
                    tcs.TrySetResult(factory());
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"[ImageExCache] Failed to create image on UI thread: {ex.Message}");
                    tcs.TrySetResult(default);
                }
            }))
        {
            Debug.WriteLine("[ImageExCache] UI image creation skipped because dispatcher enqueue failed.");
            tcs.TrySetResult(default);
        }

        return tcs.Task;
    }

    private static Task<T?> RunOnDispatcherAsync<T>(DispatcherQueue? dispatcherQueue, Func<Task<T?>> factory)
    {
        if (dispatcherQueue == null)
        {
            Debug.WriteLine("[ImageExCache] UI image creation skipped because dispatcher is unavailable.");
            return Task.FromResult<T?>(default);
        }

        if (dispatcherQueue.HasThreadAccess)
        {
            return SafeFactoryCall(factory);
        }

        var tcs = new TaskCompletionSource<T?>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!dispatcherQueue.TryEnqueue(async () =>
            {
                try
                {
                    var result = await factory().ConfigureAwait(false);
                    tcs.TrySetResult(result);
                }
                catch (Exception ex)
                {
                    Debug.WriteLine($"[ImageExCache] Failed to create image on UI thread: {ex.Message}");
                    tcs.TrySetResult(default);
                }
            }))
        {
            Debug.WriteLine("[ImageExCache] UI image creation skipped because dispatcher enqueue failed.");
            tcs.TrySetResult(default);
        }

        return tcs.Task;
    }

    private static Task<T?> SafeFactoryCall<T>(Func<T?> factory)
    {
        try
        {
            return Task.FromResult(factory());
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"[ImageExCache] Failed to decode image: {ex.Message}");
            return Task.FromResult<T?>(default);
        }
    }

    private static async Task<T?> SafeFactoryCall<T>(Func<Task<T?>> factory)
    {
        try
        {
            return await factory().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Debug.WriteLine($"[ImageExCache] Failed to decode image: {ex.Message}");
            return default;
        }
    }

    private static void RecordImageRequest(Uri uri, int decodeWidth, int decodeHeight, DecodePixelType decodeType)
    {
        var requests = Interlocked.Increment(ref _telemetryRequestCount);
        if (ShouldSample(requests))
        {
            LogTelemetry("request", uri, decodeWidth, decodeHeight, decodeType, payloadBytes: 0);
        }
    }

    private static void RecordCacheHit(Uri uri, long payloadBytes, int decodeWidth, int decodeHeight, DecodePixelType decodeType)
    {
        var hits = Interlocked.Increment(ref _telemetryCacheHitCount);
        if (ShouldSample(hits))
        {
            LogTelemetry("cache-hit", uri, decodeWidth, decodeHeight, decodeType, payloadBytes);
        }
    }

    private static void RecordCacheMiss(Uri uri, int decodeWidth, int decodeHeight, DecodePixelType decodeType)
    {
        var misses = Interlocked.Increment(ref _telemetryCacheMissCount);
        if (ShouldSample(misses))
        {
            LogTelemetry("cache-miss", uri, decodeWidth, decodeHeight, decodeType, payloadBytes: 0);
        }
    }

    private static void RecordDownloadStarted(Uri uri)
    {
        var starts = Interlocked.Increment(ref _telemetryDownloadStartCount);
        if (ShouldSample(starts))
        {
            LogTelemetry("download-start", uri, decodeWidth: 0, decodeHeight: 0, DecodePixelType.Physical, payloadBytes: 0);
        }
    }

    private static void RecordDownloadCompleted(Uri uri, int byteCount)
    {
        Interlocked.Add(ref _telemetryDownloadByteCount, byteCount);
        var successes = Interlocked.Increment(ref _telemetryDownloadSuccessCount);
        if (ShouldSample(successes))
        {
            LogTelemetry("download-success", uri, decodeWidth: 0, decodeHeight: 0, DecodePixelType.Physical, byteCount);
        }
    }

    private static void RecordDownloadFailed(Uri uri)
    {
        var failures = Interlocked.Increment(ref _telemetryDownloadFailureCount);
        if (ShouldSampleFirstOrEvery(failures))
        {
            LogTelemetry("download-fail", uri, decodeWidth: 0, decodeHeight: 0, DecodePixelType.Physical, payloadBytes: 0);
        }
    }

    private static void RecordCacheWriteStarted(long payloadBytes, TimeSpan waitTime)
    {
        Interlocked.Add(ref _telemetryCacheWriteWaitMsTotal, (long)waitTime.TotalMilliseconds);
        var starts = Interlocked.Increment(ref _telemetryCacheWriteStartCount);
        var active = Interlocked.Increment(ref _telemetryActiveCacheWriteCount);
        var isNewPeak = TryUpdatePeakActiveCacheWrites(active);

        if (isNewPeak || ShouldSample(starts) || waitTime.TotalMilliseconds >= 100)
        {
            LogTelemetry(
                $"cache-write-start:waitMs={waitTime.TotalMilliseconds:F1}",
                uri: null,
                decodeWidth: 0,
                decodeHeight: 0,
                DecodePixelType.Physical,
                payloadBytes);
        }
    }

    private static void RecordCacheWriteCompleted(long payloadBytes, bool skipped)
    {
        var completes = Interlocked.Increment(ref _telemetryCacheWriteCompleteCount);
        if (skipped || ShouldSample(completes))
        {
            LogTelemetry(
                $"cache-write-complete:skipped={skipped}",
                uri: null,
                decodeWidth: 0,
                decodeHeight: 0,
                DecodePixelType.Physical,
                payloadBytes);
        }
    }

    private static void RecordCacheWriteEnded()
    {
        Interlocked.Decrement(ref _telemetryActiveCacheWriteCount);
    }

    private static void RecordCacheWriteLockRemoved()
    {
        var removals = Interlocked.Increment(ref _telemetryCacheWriteLockRemovalCount);
        if (ShouldSample(removals))
        {
            LogTelemetry(
                "cache-write-lock-removed",
                uri: null,
                decodeWidth: 0,
                decodeHeight: 0,
                DecodePixelType.Physical,
                payloadBytes: 0);
        }
    }

    private static void RecordDecodeStarted(
        string source,
        long payloadBytes,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        bool isSvg)
    {
        if (source == "file")
        {
            Interlocked.Increment(ref _telemetryFileDecodeStartCount);
        }
        else
        {
            Interlocked.Increment(ref _telemetryByteDecodeStartCount);
        }

        var active = Interlocked.Increment(ref _telemetryActiveDecodeCount);
        var isNewPeak = TryUpdatePeakActiveDecodes(active);
        var decodeStarts = Interlocked.Read(ref _telemetryFileDecodeStartCount)
            + Interlocked.Read(ref _telemetryByteDecodeStartCount);

        if (isNewPeak || ShouldSample(decodeStarts))
        {
            LogTelemetry(
                $"decode-start:{source}:svg={isSvg}",
                uri: null,
                decodeWidth,
                decodeHeight,
                decodeType,
                payloadBytes);
        }
    }

    private static bool TryUpdatePeakActiveCacheWrites(long activeWrites)
    {
        while (true)
        {
            var currentPeak = Interlocked.Read(ref _telemetryPeakActiveCacheWriteCount);
            if (activeWrites <= currentPeak)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _telemetryPeakActiveCacheWriteCount, activeWrites, currentPeak) == currentPeak)
            {
                return true;
            }
        }
    }

    private static void RecordDecodeCompleted(string source, bool success)
    {
        var count = success
            ? Interlocked.Increment(ref _telemetryDecodeSuccessCount)
            : Interlocked.Increment(ref _telemetryDecodeNullCount);

        if (!success || ShouldSample(count))
        {
            LogTelemetry(
                $"decode-complete:{source}:success={success}",
                uri: null,
                decodeWidth: 0,
                decodeHeight: 0,
                DecodePixelType.Physical,
                payloadBytes: 0);
        }
    }

    private static void RecordDecodeCanceled(string source)
    {
        var cancels = Interlocked.Increment(ref _telemetryDecodeCancelCount);
        if (ShouldSampleFirstOrEvery(cancels))
        {
            LogTelemetry(
                $"decode-cancel:{source}",
                uri: null,
                decodeWidth: 0,
                decodeHeight: 0,
                DecodePixelType.Physical,
                payloadBytes: 0);
        }
    }

    private static void RecordDecodeFailed(string source, Exception ex)
    {
        Interlocked.Increment(ref _telemetryDecodeFailureCount);
        Debug.WriteLine($"[ImageExTelemetry] Reason=decode-fail:{source} Error={ex.GetType().Name}:{ex.Message}");
        LogTelemetry(
            $"decode-fail:{source}",
            uri: null,
            decodeWidth: 0,
            decodeHeight: 0,
            DecodePixelType.Physical,
            payloadBytes: 0);
    }

    private static void RecordDecodeEnded()
    {
        Interlocked.Decrement(ref _telemetryActiveDecodeCount);
    }

    private static bool TryUpdatePeakActiveDecodes(long activeDecodes)
    {
        while (true)
        {
            var currentPeak = Interlocked.Read(ref _telemetryPeakActiveDecodeCount);
            if (activeDecodes <= currentPeak)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _telemetryPeakActiveDecodeCount, activeDecodes, currentPeak) == currentPeak)
            {
                return true;
            }
        }
    }

    private static bool ShouldSample(long count)
    {
        return count > 0 && count % TelemetrySampleInterval == 0;
    }

    private static bool ShouldSampleFirstOrEvery(long count)
    {
        return count == 1 || ShouldSample(count);
    }

    /// <summary>
    /// Samples process memory and writes cache counters to the debug output without changing those counters.
    /// </summary>
    [Conditional("DEBUG")]
    private static void LogTelemetry(
        string reason,
        Uri? uri,
        int decodeWidth,
        int decodeHeight,
        DecodePixelType decodeType,
        long payloadBytes)
    {
        var memory = CaptureTelemetryMemory();
        var host = uri?.Host ?? string.Empty;
        Debug.WriteLine(
            "[ImageExTelemetry] " +
            $"Reason={reason} " +
            $"Host={host} " +
            $"DecodeWidth={decodeWidth} " +
            $"DecodeHeight={decodeHeight} " +
            $"DecodeType={decodeType} " +
            $"PayloadKB={payloadBytes / 1024.0:F1} " +
            $"Requests={Interlocked.Read(ref _telemetryRequestCount)} " +
            $"CacheHits={Interlocked.Read(ref _telemetryCacheHitCount)} " +
            $"CacheMisses={Interlocked.Read(ref _telemetryCacheMissCount)} " +
            $"DownloadStarts={Interlocked.Read(ref _telemetryDownloadStartCount)} " +
            $"DownloadSuccesses={Interlocked.Read(ref _telemetryDownloadSuccessCount)} " +
            $"DownloadFailures={Interlocked.Read(ref _telemetryDownloadFailureCount)} " +
            $"DownloadMB={ToMegabytes(Interlocked.Read(ref _telemetryDownloadByteCount)):F1} " +
            $"CacheWriteStarts={Interlocked.Read(ref _telemetryCacheWriteStartCount)} " +
            $"CacheWriteCompletes={Interlocked.Read(ref _telemetryCacheWriteCompleteCount)} " +
            $"CacheWriteWaitMsTotal={Interlocked.Read(ref _telemetryCacheWriteWaitMsTotal)} " +
            $"ActiveCacheWrites={Interlocked.Read(ref _telemetryActiveCacheWriteCount)} " +
            $"PeakActiveCacheWrites={Interlocked.Read(ref _telemetryPeakActiveCacheWriteCount)} " +
            $"CacheWriteLockRemovals={Interlocked.Read(ref _telemetryCacheWriteLockRemovalCount)} " +
            $"FileDecodeStarts={Interlocked.Read(ref _telemetryFileDecodeStartCount)} " +
            $"ByteDecodeStarts={Interlocked.Read(ref _telemetryByteDecodeStartCount)} " +
            $"DecodeSuccesses={Interlocked.Read(ref _telemetryDecodeSuccessCount)} " +
            $"DecodeNulls={Interlocked.Read(ref _telemetryDecodeNullCount)} " +
            $"DecodeCancels={Interlocked.Read(ref _telemetryDecodeCancelCount)} " +
            $"DecodeFailures={Interlocked.Read(ref _telemetryDecodeFailureCount)} " +
            $"ActiveDecodes={Interlocked.Read(ref _telemetryActiveDecodeCount)} " +
            $"PeakActiveDecodes={Interlocked.Read(ref _telemetryPeakActiveDecodeCount)} " +
            $"ManagedMB={memory.ManagedMB:F1} " +
            $"WorkingSetMB={memory.WorkingSetMB:F1} " +
            $"PrivateMB={memory.PrivateMB:F1}");
    }

    private static (double ManagedMB, double WorkingSetMB, double PrivateMB) CaptureTelemetryMemory()
    {
        var managedBytes = GC.GetTotalMemory(false);
        var workingSetBytes = 0L;
        var privateBytes = 0L;

        try
        {
            using var process = Process.GetCurrentProcess();
            workingSetBytes = process.WorkingSet64;
            privateBytes = process.PrivateMemorySize64;
        }
        catch
        {
            // Diagnostic only. Ignore failures.
        }

        return (ToMegabytes(managedBytes), ToMegabytes(workingSetBytes), ToMegabytes(privateBytes));
    }

    private static double ToMegabytes(long bytes)
    {
        return bytes / (1024.0 * 1024.0);
    }

    private async Task EnforceCleanupIfNeededAsync()
    {
        var now = DateTimeOffset.UtcNow;
        if (now - _lastCleanup < TimeSpan.FromMinutes(ImageExCacheConstants.CleanupIntervalMinutes))
            return;

        if (!await _cleanupLock.WaitAsync(0).ConfigureAwait(false))
            return; // Another cleanup in progress

        try
        {
            _lastCleanup = now;
            var removed = 0;
            long freedBytes = 0;
            RemoveAbandonedSourceFiles(
                Path.GetDirectoryName(_diskCache.GetFilePath("original-temp", ".tmp"))!,
                now.UtcDateTime - TimeSpan.FromDays(1));

            // Scan the initial size when needed.
            if (!_initialSizeScanned)
            {
                await _diskCache.EnsureMetadataLoadedAsync().ConfigureAwait(false);
                _initialSizeScanned = true;
            }

            // Phase 1: Remove expired entries (TTL)
            foreach (var kvp in _diskCache.GetAllEntries())
            {
                if ((now - kvp.Value.DownloadedUtc).TotalDays > MaxCacheDays)
                {
                    var path = _diskCache.GetFilePath(kvp.Key, kvp.Value.Extension);
                    if (_diskCache.TryDeleteFile(path))
                    {
                        _diskCache.RemoveEntry(kvp.Key);
                        freedBytes += kvp.Value.SizeBytes;
                        removed++;
                    }
                }
            }

            // Phase 2: LRU eviction if over size
            var totalSize = _diskCache.GetTotalSizeBytes();
            if (totalSize > MaxCacheSizeBytes)
            {
                var targetSize = (long)(MaxCacheSizeBytes * ImageExCacheConstants.CleanupTargetRatio);
                var sorted = _diskCache.GetAllEntries()
                    .OrderBy(e => e.Value.LastAccessUtc) // LRU first
                    .ToList();

                foreach (var kvp in sorted)
                {
                    if (totalSize <= targetSize) break;

                    var path = _diskCache.GetFilePath(kvp.Key, kvp.Value.Extension);
                    if (_diskCache.TryDeleteFile(path))
                    {
                        _diskCache.RemoveEntry(kvp.Key);
                        totalSize -= kvp.Value.SizeBytes;
                        freedBytes += kvp.Value.SizeBytes;
                        removed++;
                    }
                }
            }

            await _diskCache.FlushMetadataAsync().ConfigureAwait(false);
            if (removed > 0)
            {
                Debug.WriteLine($"[ImageExCache] Cleanup: {removed} files, {freedBytes / 1024 / 1024}MB freed");
            }
        }
        finally
        {
            _cleanupLock.Release();
        }
    }

    public void Dispose()
        => DisposeAsync().AsTask().GetAwaiter().GetResult();

    public ValueTask DisposeAsync()
    {
        lock (_lifetimeGate)
        {
            if (_disposeTask is null)
            {
                _disposed = true;
                _originalShutdown.Cancel();
                var operationsDrained = _activeOperations == 0
                    ? Task.CompletedTask
                    : (_operationsDrained = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                _httpClient.Dispose();
                _disposeTask = DisposeCoreAsync(operationsDrained);
            }

            return new ValueTask(_disposeTask);
        }
    }

    private async Task DisposeCoreAsync(Task operationsDrained)
    {
        await operationsDrained.ConfigureAwait(false);
        _originalShutdown.Dispose();
        try
        {
            await _diskCache.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _cleanupLock.Dispose();
            _downloadConcurrency.Dispose();
            _decodeConcurrency.Dispose();
            _decodePersistenceConcurrency.Dispose();
            CacheWriteLock[] writeLocks;
            lock (_cacheWriteLocksGate)
            {
                writeLocks = _cacheWriteLocks.Values.ToArray();
                _cacheWriteLocks.Clear();
            }

            foreach (var writeLock in writeLocks)
            {
                writeLock.Dispose();
            }

            lock (_smallDecodedImageCacheLock)
            {
                _smallDecodedImageCache.Clear();
                _smallDecodedImageCacheLru.Clear();
                _smallDecodedImageCacheBytes = 0;
            }

            GC.SuppressFinalize(this);
        }
    }
}
