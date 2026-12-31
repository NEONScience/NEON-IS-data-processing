##############################################################################################
#' @title Unit test for Wrapper for Continuous Discharge Prediction
#'
#' @author
#' Nora Catolico \email{ncatolico@battelleecology.org} \cr
#'
#' @description Unit tests for wrap.discharge.predict.R. Verify corrected CSD
#' pass-through, filtering/publication of supplemental OS tables, required and
#' optional input handling, the all-NA water column height path, and TOMB USGS
#' publication output (regression selection, day filtering, and error handling).
#' Full BaM modeling is not exercised because it requires the BaM executable.
#'
#' @param DirIn Character value. The input path to the discharge datum.
#'
#' @param DirOutBase Character value. The base file path for the output data.
#'
#' @param log A logger object as produced by NEONprocIS.base::def.log.init to
#' produce structured log output.
#'
#' @references
#' License: (example) GNU AFFERO GENERAL PUBLIC LICENSE Version 3, 19 November 2007
#'
#' changelog and author contributions
#   Nora Catolico (2026-08-11)
#'     Original Creation
#   Nora Catolico (2026-11-24)
#'     Add TOMB USGS publication test
#   Nora Catolico (2026-12-07)
#'     Cover supplemental table publication, required/optional inputs, all-NA
#'     water column height, and TOMB regression selection and error handling
#
##############################################################################################

context("\n                       Unit test of wrap.discharge.predict.R\n")

source('../../flow.discharge.predict/wrap.discharge.predict.R')
suppressPackageStartupMessages(library(dplyr))

# ---- Shared helpers ---------------------------------------------------------

osPrefixDP1 <- 'NEON.DOM.SITE.DP1.00133.001.'
osPrefixDP4 <- 'NEON.DOM.SITE.DP4.00133.001.'
fileGaugeWcr <- paste0(osPrefixDP1, 'csd_gaugeWaterColumnRegression_pub.parquet')
fileGaugePress <- paste0(osPrefixDP4, 'sdrc_gaugePressureRelationship_pub.parquet')
fileGaugePressOut <- paste0(osPrefixDP1, 'sdrc_gaugePressureRelationship_pub.parquet')
fileBiasShift <- paste0(osPrefixDP1, 'csd_constantBiasShift_pub.parquet')
fileGapFillReg <- paste0(osPrefixDP1, 'csd_gapFillingRegression_pub.parquet')
fileGapMap <- paste0(osPrefixDP1, 'csd_dataGapToFillMethodMapping_pub.parquet')
fileUsgsReg <- paste0(osPrefixDP1, 'csd_dischargeRegressionUSGS_pub.parquet')

csdColHeaders <- c('startDateTime', 'endDateTime', 'stationHorizontalID', 'curveID',
                   'regressionID', 'stageContinuous', 'stageTotalUncert',
                   'dischargeContinuous', 'dischargeUpperParamUncert',
                   'dischargeLowerParamUncert', 'dischargeUpperRemnUncert',
                   'dischargeLowerRemnUncert', 'dischargeCorrectionApplied',
                   'dischargeGapFilledInterpolation', 'dischargeGapFilledConstant',
                   'dischargeGapFilledUSGS', 'dischargeCorrectedShiftPre',
                   'dischargeCorrectedShiftPost', 'waterColumnHeightContinuous',
                   'waterColumnHeightCorrectionApplied',
                   'waterColumnHeightGapFilledInterpolation',
                   'waterColumnHeightGapFilledConstant',
                   'waterColumnHeightGapFilledTransducer',
                   'waterColumnHeightGapFilledConductivity',
                   'waterColumnHeightCorrectedShiftPre',
                   'waterColumnHeightCorrectedShiftPost',
                   'waterColumnHeightNullFailQM', 'dischargeFinalQF')

writeParq <- function(data, path) {
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  out <- try(NEONprocIS.base::def.wrte.parq(data = data, NameFile = path, Schm = NULL),
             silent = TRUE)
  testthat::expect_false(inherits(out, 'try-error'))
  invisible(path)
}

readParq <- function(path) {
  NEONprocIS.base::def.read.parq(NameFile = path, log = NEONprocIS.base::def.log.init(Lvl = 'warn'))
}

# Build a Pachyderm-shaped datum under a temp root; cleaned up when the calling test ends.
makeDatum <- function(repoName, date, env = parent.frame()) {
  testRoot <- tempfile('wrap-discharge-predict-')
  withr::defer(unlink(testRoot, recursive = TRUE), envir = env)
  dirIn <- file.path(testRoot, 'pfs/l4discharge_predictgroup_tmp',
                     format(as.Date(date), '%Y/%m/%d'), repoName)
  dir.create(file.path(dirIn, 'data'), recursive = TRUE)
  dirOutBase <- file.path(testRoot, 'out')
  dirRepo <- NEONprocIS.base::def.dir.splt.pach.time(dirIn)$dirRepo
  list(dirIn = dirIn,
       dirData = file.path(dirIn, 'data'),
       dirOutBase = dirOutBase,
       dirErr = file.path(testRoot, 'err'),
       dirOutData = file.path(paste0(dirOutBase, dirRepo), 'data'))
}

# Required non-TOMB OS tables: one row ends on 2024-09-01 and the others do not.
writeRequiredOsTables <- function(dirData) {
  writeParq(data.frame(
    regressionID = c('BLUE.2024.reg.1', 'BLUE.2023.reg.1'),
    regressionStartDate = c('2024-01-01 00:00:00', '2023-01-01 00:00:00'),
    regressionEndDate = c('2024-09-01 23:59:00', '2023-12-31 23:59:00'),
    stringsAsFactors = FALSE
  ), file.path(dirData, fileGaugeWcr))
  writeParq(data.frame(
    regressionID = c('BLUE.2024.reg.1', 'BLUE.2024.reg.1', 'BLUE.2024.reg.1'),
    endDate = c('2024-09-01T14:00:00Z', '2024-08-15T14:00:00Z', '2024-09-02T00:00:00Z'),
    gaugeHeight = c(0.5, 0.4, 0.6),
    calcWaterColumnHeight = c(0.3, 0.2, 0.4),
    stringsAsFactors = FALSE
  ), file.path(dirData, fileGaugePress))
}

writeOptionalOsTables <- function(dirData) {
  for (f in c(fileBiasShift, fileGapFillReg, fileGapMap)) {
    writeParq(data.frame(
      recordID = c('keep', 'drop-before', 'drop-after'),
      endDate = c('2024-09-01T08:00:00Z', '2024-08-31T23:59:00Z', '2024-09-02T00:00:00Z'),
      stringsAsFactors = FALSE
    ), file.path(dirData, f))
  }
}

writeCorrectedCsd <- function(dirData, fileName) {
  writeParq(data.frame(
    startDateTime = as.POSIXct(c('2024-09-01 00:00:00', '2024-09-01 00:15:00'), tz = 'UTC'),
    endDateTime = as.POSIXct(c('2024-09-01 00:15:00', '2024-09-01 00:30:00'), tz = 'UTC'),
    stationHorizontalID = '110',
    dischargeContinuous = c(12.34, 56.78),
    dischargeFinalQF = c(0, 0),
    dischargeCorrectionApplied = c(0, 0),
    waterColumnHeightCorrectionApplied = c(0, 0),
    dischargeCorrectedShiftPost = c(0, 0),
    dischargeCorrectedShiftPre = c(0, 0),
    dischargeGapFilledUSGS = c(0, 1),
    dischargeGapFilledConstant = c(0, 0),
    dischargeGapFilledInterpolation = c(0, 0),
    waterColumnHeightNullFailQM = c(90, 100)
  ), file.path(dirData, fileName))
}

# TOMB datum with an EOS file (needed for site/HOR/file name) and USGS regression table.
makeTombDatum <- function(regression, env = parent.frame()) {
  datum <- makeDatum('l4discharge_TOMB101100', '2021-09-05', env = env)
  writeParq(data.frame(surfacewaterColumnHeight = 1),
            file.path(datum$dirIn, 'surfacewater-physical_TOMB101100', 'data',
                      'surfacewater-physical_TOMB101100_2021-09-05_EOS_1_min_001.parquet'))
  writeParq(regression, file.path(datum$dirData, fileUsgsReg))
  datum$outFile <- file.path(datum$dirOutData,
                             'l4discharge_TOMB101100_2021-09-05_CSD_USGS_100.parquet')
  datum
}

tombRegression <- function(ids = 'TOMB.USGS.2021.reg.1',
                           start = '2020-01-01 00:00:00',
                           end = '2022-01-01 00:00:00',
                           endDate = '2021-09-05T15:00:00Z',
                           slope = 1) {
  data.frame(
    usgsDischargeRegStartDate = start,
    usgsDischargeRegEndDate = end,
    usgsDischargeRegID = ids,
    usgsDischargeRegSlope = slope,
    usgsDischargeRegSlopeSE = 0.1,
    usgsDischargeRegIntercept = 0,
    usgsDischargeRegInterceptSE = 0.05,
    usgsSiteNumber = '1234567',
    endDate = endDate,
    stringsAsFactors = FALSE
  )
}

mockUsgsTimes <- c('2021-09-04 23:45:00', '2021-09-05 00:00:00', '2021-09-05 12:00:00',
                   '2021-09-05 23:30:00', '2021-09-05 23:45:00', '2021-09-06 00:00:00')

runWrapper <- function(datum) {
  wrap.discharge.predict(DirIn = datum$dirIn,
                         DirOutBase = datum$dirOutBase,
                         SchmCSDOut = NULL,
                         SchmUSGSOut = NULL,
                         log = NEONprocIS.base::def.log.init(Lvl = 'warn'))
}

# ---- Corrected CSD pass-through (non-TOMB) ---------------------------------

test_that("corrected CSD is passed through with derived fields and full column set", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  csdName <- 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet'
  writeCorrectedCsd(datum$dirData, csdName)
  writeRequiredOsTables(datum$dirData)
  writeOptionalOsTables(datum$dirData)

  runWrapper(datum)

  outPath <- file.path(datum$dirOutData, csdName)
  testthat::expect_true(file.exists(outPath))
  csdOut <- readParq(outPath)
  testthat::expect_equal(names(csdOut), csdColHeaders)
  testthat::expect_equal(nrow(csdOut), 2)
  testthat::expect_equal(round(csdOut$dischargeContinuous, 2), c(12.34, 56.78))
  # A correction/gap-fill flag of 1 sets dischargeCorrectionApplied; otherwise 0.
  testthat::expect_equal(as.numeric(csdOut$dischargeCorrectionApplied), c(0, 1))
  # Input holds percent valid; output is percent null/failed.
  testthat::expect_equal(as.numeric(csdOut$waterColumnHeightNullFailQM), c(10, 0))
  # Columns absent from the input are added as NA.
  testthat::expect_true(all(is.na(csdOut$curveID)))
  testthat::expect_true(all(is.na(csdOut$stageContinuous)))
})

test_that("supplemental OS tables are filtered to records ending on the datum day", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeCorrectedCsd(datum$dirData, 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet')
  writeRequiredOsTables(datum$dirData)
  writeOptionalOsTables(datum$dirData)

  runWrapper(datum)

  wcrOut <- readParq(file.path(datum$dirOutData, fileGaugeWcr))
  testthat::expect_equal(wcrOut$regressionID, 'BLUE.2024.reg.1')

  # Records ending at the next day's midnight are excluded.
  pressOut <- readParq(file.path(datum$dirOutData, fileGaugePressOut))
  testthat::expect_equal(pressOut$endDate, '2024-09-01T14:00:00Z')

  for (f in c(fileBiasShift, fileGapFillReg, fileGapMap)) {
    optOut <- readParq(file.path(datum$dirOutData, f))
    testthat::expect_equal(optOut$recordID, 'keep', info = f)
  }
})

test_that("optional OS tables may be absent and empty filtered tables are not written", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  csdName <- 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet'
  writeCorrectedCsd(datum$dirData, csdName)
  writeRequiredOsTables(datum$dirData)
  # No regression ends on the datum day.
  writeParq(data.frame(
    regressionID = 'BLUE.2023.reg.1',
    regressionStartDate = '2023-01-01 00:00:00',
    regressionEndDate = '2023-12-31 23:59:00',
    stringsAsFactors = FALSE
  ), file.path(datum$dirData, fileGaugeWcr))

  testthat::expect_no_error(runWrapper(datum))

  testthat::expect_true(file.exists(file.path(datum$dirOutData, csdName)))
  testthat::expect_false(file.exists(file.path(datum$dirOutData, fileGaugeWcr)))
  testthat::expect_true(file.exists(file.path(datum$dirOutData, fileGaugePressOut)))
  for (f in c(fileBiasShift, fileGapFillReg, fileGapMap)) {
    testthat::expect_false(file.exists(file.path(datum$dirOutData, f)), info = f)
  }
})

test_that("missing required OS tables stop processing", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeCorrectedCsd(datum$dirData, 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet')
  testthat::expect_error(runWrapper(datum))

  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeCorrectedCsd(datum$dirData, 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet')
  writeRequiredOsTables(datum$dirData)
  file.remove(file.path(datum$dirData, fileGaugePress))
  testthat::expect_error(runWrapper(datum))
})

test_that("a datum with neither SWE nor CSD data stops processing", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeRequiredOsTables(datum$dirData)
  testthat::expect_error(runWrapper(datum))
})

# ---- Uncorrected SWE path (non-TOMB) ----------------------------------------

test_that("all-NA water column height yields flagged CSD output without running BaM", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeRequiredOsTables(datum$dirData)
  fixtureBaM <- file.path('pfs/l4discharge_predictgroup/2024/09/01/l4discharge_BLUE110100/BaM_beta')
  testthat::skip_if_not(dir.exists(fixtureBaM), 'BaM_beta fixture not available')
  file.copy(fixtureBaM, datum$dirIn, recursive = TRUE)

  times <- as.POSIXct('2024-09-01 00:00:00', tz = 'UTC') + 60 * (0:29)
  writeParq(data.frame(
    startDateTime = times,
    endDateTime = times + 60,
    surfacewaterColumnHeight = NA_real_,
    surfacewaterColumnNonSysUncert = NA_real_,
    surfacewaterColumnHeightFinalQF = 1,
    surfacewaterColumnHeightFinalQFSciRvw = 0
  ), file.path(datum$dirIn, 'surfacewater-physical_BLUE110100', 'data',
               'surfacewater-physical_BLUE110100_2024-09-01_EOS_1_min_001.parquet'))

  runWrapper(datum)

  outPath <- file.path(datum$dirOutData, 'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet')
  testthat::expect_true(file.exists(outPath))
  csdOut <- readParq(outPath)
  testthat::expect_equal(names(csdOut), csdColHeaders)
  testthat::expect_gt(nrow(csdOut), 0)
  testthat::expect_true(all(csdOut$stationHorizontalID == '110'))
  testthat::expect_true(all(is.na(csdOut$dischargeContinuous)))
  testthat::expect_true(all(as.numeric(csdOut$dischargeFinalQF) == 1))
  testthat::expect_true(all(as.numeric(csdOut$waterColumnHeightNullFailQM) == 100))
})

test_that("a full day of 1-min data yields only that day's 15-min intervals", {
  datum <- makeDatum('l4discharge_BLUE110100', '2024-09-01')
  writeRequiredOsTables(datum$dirData)
  fixtureBaM <- file.path('pfs/l4discharge_predictgroup/2024/09/01/l4discharge_BLUE110100/BaM_beta')
  testthat::skip_if_not(dir.exists(fixtureBaM), 'BaM_beta fixture not available')
  file.copy(fixtureBaM, datum$dirIn, recursive = TRUE)

  times <- as.POSIXct('2024-09-01 00:00:00', tz = 'UTC') + 60 * (0:1439)
  writeParq(data.frame(
    startDateTime = times,
    endDateTime = times + 60,
    surfacewaterColumnHeight = NA_real_,
    surfacewaterColumnNonSysUncert = NA_real_,
    surfacewaterColumnHeightFinalQF = 1,
    surfacewaterColumnHeightFinalQFSciRvw = 0
  ), file.path(datum$dirIn, 'surfacewater-physical_BLUE110100', 'data',
               'surfacewater-physical_BLUE110100_2024-09-01_EOS_1_min_001.parquet'))

  runWrapper(datum)

  csdOut <- readParq(file.path(datum$dirOutData,
                               'l4discharge_BLUE110100_2024-09-01_CSD_15_min_015.parquet'))
  expectedStarts <- as.POSIXct('2024-09-01 00:00:00', tz = 'UTC') + 900 * (0:95)
  testthat::expect_equal(as.numeric(csdOut$startDateTime), as.numeric(expectedStarts))
  testthat::expect_equal(as.numeric(csdOut$endDateTime), as.numeric(expectedStarts + 900))
})

# ---- TOMB USGS publication --------------------------------------------------

test_that("TOMB USGS discharge is published with regression estimates", {
  datum <- makeTombDatum(rbind(
    tombRegression(),
    # Older, non-overlapping regression with a different slope must not be used.
    tombRegression(ids = 'TOMB.USGS.2019.reg.1', start = '2018-01-01 00:00:00',
                   end = '2019-12-31 00:00:00', endDate = '2019-12-31T00:00:00Z', slope = 2)
  ))

  retrievedArgs <- NULL
  testthat::local_mocked_bindings(
    read_waterdata_continuous = function(monitoring_location_id, parameter_code, time) {
      retrievedArgs <<- list(monitoring_location_id = monitoring_location_id,
                             parameter_code = parameter_code,
                             time = time)
      data.frame(time = as.POSIXct(mockUsgsTimes, tz = 'UTC'),
                 value = c(9, 1, 2, 3, 4, 9),
                 qualifier = c('A', 'A', 'P', 'A', 'A', 'A'))
    },
    .package = 'dataRetrieval'
  )

  runWrapper(datum)

  testthat::expect_equal(retrievedArgs$monitoring_location_id, 'USGS-01234567')
  testthat::expect_equal(retrievedArgs$parameter_code, '00060')
  testthat::expect_true(file.exists(datum$outFile))

  usgsOut <- readParq(datum$outFile)
  # Only readings within the datum day (00:00 through 23:45) are kept.
  expectedTimes <- as.POSIXct(mockUsgsTimes[2:5], tz = 'UTC')
  testthat::expect_equal(nrow(usgsOut), 4)
  testthat::expect_equal(as.numeric(usgsOut$startDate), as.numeric(expectedTimes))
  testthat::expect_equal(as.numeric(usgsOut$endDate), as.numeric(expectedTimes))
  testthat::expect_true(all(c(
    'startDate', 'endDate', 'siteID', 'stationHorizontalID', 'namedLocation',
    'usgsSiteNumber', 'usgsDischargeRegID', 'usgsDischarge',
    'regressionDerivedDischarge', 'withRegressionUncQLower1Std',
    'withRegressionUncQUpper1Std', 'withRegressionUncQLower2Std',
    'withRegressionUncQUpper2Std', 'usgsDownloadDate', 'usgsValueQualCode',
    'dischargeFinalQF'
  ) %in% names(usgsOut)))
  testthat::expect_equal(usgsOut$siteID, rep('TOMB', 4))
  testthat::expect_equal(usgsOut$stationHorizontalID, rep('101', 4))
  testthat::expect_equal(usgsOut$usgsSiteNumber, rep('01234567', 4))
  testthat::expect_equal(usgsOut$usgsDischargeRegID, rep('TOMB.USGS.2021.reg.1', 4))
  testthat::expect_equal(usgsOut$usgsValueQualCode, c('A', 'P', 'A', 'A'))
  testthat::expect_equal(as.numeric(usgsOut$dischargeFinalQF), c(0, 0, 0, 0))
  testthat::expect_false(any(is.na(usgsOut$usgsDownloadDate)))
  testthat::expect_equal(as.numeric(usgsOut$usgsDownloadDate) %% 1, rep(0, 4))

  discharge <- c(1, 2, 3, 4) * 28.316847
  logDischarge <- log10(discharge)
  testthat::expect_equal(usgsOut$usgsDischarge, discharge, tolerance = 1e-5)
  testthat::expect_equal(usgsOut$regressionDerivedDischarge, discharge, tolerance = 1e-5)
  testthat::expect_equal(usgsOut$withRegressionUncQLower1Std,
                         10^(logDischarge * (1 - 0.1) - 0.05), tolerance = 1e-5)
  testthat::expect_equal(usgsOut$withRegressionUncQUpper1Std,
                         10^(logDischarge * (1 + 0.1) + 0.05), tolerance = 1e-5)
  testthat::expect_equal(usgsOut$withRegressionUncQLower2Std,
                         10^(logDischarge * (1 - 1.96 * 0.1) - 1.96 * 0.05), tolerance = 1e-5)
  testthat::expect_equal(usgsOut$withRegressionUncQUpper2Std,
                         10^(logDischarge * (1 + 1.96 * 0.1) + 1.96 * 0.05), tolerance = 1e-5)

  # Only the regression record ending on the datum day is published.
  regOut <- readParq(file.path(datum$dirOutData, fileUsgsReg))
  testthat::expect_equal(regOut$usgsDischargeRegID, 'TOMB.USGS.2021.reg.1')
})

test_that("TOMB falls back to the most recent regression when none cover the day", {
  datum <- makeTombDatum(rbind(
    tombRegression(ids = 'TOMB.USGS.2018.reg.1', start = '2018-01-01 00:00:00',
                   end = '2018-12-31 00:00:00', endDate = '2018-12-31T00:00:00Z', slope = 2),
    tombRegression(ids = 'TOMB.USGS.2019.reg.1', start = '2019-01-01 00:00:00',
                   end = '2019-12-31 00:00:00', endDate = '2019-12-31T00:00:00Z')
  ))
  testthat::local_mocked_bindings(
    read_waterdata_continuous = function(monitoring_location_id, parameter_code, time) {
      data.frame(time = as.POSIXct('2021-09-05 12:00:00', tz = 'UTC'), value = 10, qualifier = 'A')
    },
    .package = 'dataRetrieval'
  )

  runWrapper(datum)

  usgsOut <- readParq(datum$outFile)
  testthat::expect_equal(usgsOut$usgsDischargeRegID, 'TOMB.USGS.2019.reg.1')
  testthat::expect_equal(usgsOut$regressionDerivedDischarge, 10 * 28.316847, tolerance = 1e-5)
  # No regression record ends on the datum day, so none is published.
  testthat::expect_false(file.exists(file.path(datum$dirOutData, fileUsgsReg)))
})

test_that("TOMB stops with no USGS call when the site has no regression records", {
  datum <- makeTombDatum(tombRegression(ids = 'BLUE.USGS.2021.reg.1'))
  usgsCalls <- 0
  testthat::local_mocked_bindings(
    read_waterdata_continuous = function(...) {
      usgsCalls <<- usgsCalls + 1
      data.frame(time = as.POSIXct('2021-09-05 12:00:00', tz = 'UTC'), value = 1, qualifier = 'A')
    },
    .package = 'dataRetrieval'
  )

  testthat::expect_error(runWrapper(datum))
  testthat::expect_equal(usgsCalls, 0)
  testthat::expect_false(file.exists(datum$outFile))
})

test_that("TOMB stops when USGS data cannot be retrieved", {
  datum <- makeTombDatum(tombRegression())
  testthat::local_mocked_bindings(
    read_waterdata_continuous = function(...) stop('service unavailable'),
    .package = 'dataRetrieval'
  )

  testthat::expect_error(runWrapper(datum))
  testthat::expect_false(file.exists(datum$outFile))
})

test_that("TOMB writes nothing when USGS returns no records for the day", {
  datum <- makeTombDatum(tombRegression())
  testthat::local_mocked_bindings(
    read_waterdata_continuous = function(...) {
      data.frame(time = as.POSIXct('2021-09-06 06:00:00', tz = 'UTC'), value = 1, qualifier = 'A')
    },
    .package = 'dataRetrieval'
  )

  testthat::expect_no_error(runWrapper(datum))
  testthat::expect_false(file.exists(datum$outFile))
  testthat::expect_false(file.exists(file.path(datum$dirOutData, fileUsgsReg)))
})
