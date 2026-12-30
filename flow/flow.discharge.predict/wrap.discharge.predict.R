##############################################################################################
#' @title Model 1-Min Water Column Height to 15-Min Discharge Data

#' @author
#' Zachary Nickerson \email{nickerson@battelleecology.org}

#' @description Wrapper function. Average water column height data to 15-min; 
#' model continuous stage based on the relationship between gauge height and 
#' water column height; model continuous discharge using a 3rd party Bayesian 
#' model executable.

#' @param DirIn Character value. The input path to the data from a single 
#' source ID, structured as follows:
#' #/pfs/surfacewaterPhysical_level1_group_consolidate_srf/yyyy/mm/dd/source-id/#,
#' where # indicates any number of parent and child directories 
#' of any name, so long as they are not 'pfs' or recognizable as the 
#' 'yyyy/mm/dd' structure which indicates the 4-digit year, 2-digit month, and
#' 2-digit day. The source-id is the unique identifier of the sensor. \cr
#'
#' Nested within this path are the folders:
#'         /data
#'         /location
#'         /flags
#'         
#' @param DirOutBase Character value. The output path that will replace the 
#' #/pfs/BASE_REPO portion of DirInWch.
#' 
#' @param SchmCSDOut Character value (optional). The full path to the avro schema for the output CSD data file.
#' 
#' @param SchmUSGSOut Character value (optional). The full path to the avro schema for the output USGS data file.
#' 
#' @param log Object (optional). A logging object created by \code{\link[NEONprocIS.base]{def.log.init}}.
#' 
#' @return A repository in DirOutBase containing the merged and filtered Kafka
#' output, where DirOutBase replaces BASE_REPO of argument \code{DirInWch} but 
#' otherwise retains the child directory structure of the input path.

#' @references
#' License: (example) GNU AFFERO GENERAL PUBLIC LICENSE Version 3, 19 November 2007

#' @keywords Currently none

#' @examples
#' # Not run
# DirIn <- '/home/nickerson/Git/pfs/l4discharge_csd_swe_os_group_and_parse/2021/09/05/l4discharge_TOMB101100'
# DirBaM <- '/home/nickerson/Git/NEON-IS-data-processing/flow/flow.discharge.predict/BaM_beta'
# DirOutBase <- "/home/nickerson/pfs/out"
# SchmCSDOut="/home/nickerson/pfs/l4discharge_avro_schemas/l4discharge/l4discharge_dp04.avsc"
# SchmUSGSOut="/home/nickerson/pfs/l4discharge_avro_schemas/l4discharge/l4discharge_dp04_usgs.avsc"
# log <- NEONprocIS.base::def.log.init(Lvl = "debug")
# wrap.discharge.predict(DirIn=DirIn,
#                        DirOutBase=DirOutBase,
#                        SchmCSDOut=SchmCSDOut,
#                        SchmUSGSOut=SchmUSGSOut,
#                        log=log)

#' @seealso None currently

# changelog and author contributions / copyrights
#   Zachary Nickerson (2025-09-18)
#     original creation
#   Nora Catolico (2025-12-17) 
#     added error logging, updates to better interact with pachyderm
#   Nora Catolico (2026-08-03) 
#     change BaM_beta source
#   Nora Catolico(2026-09-07)
#     updated to use parquet files
#   Nora Catolico(2026-09-23)
#     updated for NA watercolumn data handling
#   Zachary Nickerson (2026-11-24)
#     added code for processing USGS discharge data
#   Nora Catolico (2026-11-24)
#     vectorized handling of USGS discharge data, update documentation
#   Nora Catolico (2026-12-07)
#     updated to filter supplemental tables that should be included in output
##############################################################################################
wrap.discharge.predict <- function(DirIn,
                                   DirOutBase,
                                   SchmCSDOut=NULL,
                                   SchmUSGSOut=NULL,
                                   log=NULL
){

  # Gather info about the input directory (including date), and create base output directory
  InfoDirIn <- NEONprocIS.base::def.dir.splt.pach.time(DirIn)
  DirInData <- fs::path(DirIn,'data')
  DirBaM <- fs::path(DirIn,'BaM_beta')
  startDate <- lubridate::floor_date(InfoDirIn$time, unit = "day")
  startDate <- lubridate::with_tz(startDate, tzone = "UTC")
  nextDate <- startDate + lubridate::days(1)
  site <- base::substr(base::sub(".*_", "", base::basename(InfoDirIn$dirRepo)), 1, 4)
  
  # create output 
  DirOutData <- base::paste0(DirOutBase,InfoDirIn$dirRepo,'/data')
  base::dir.create(DirOutData,recursive=TRUE)
  
  # Determine the type of file available ####
  DirInOSData <- paste0(DirIn,"/data")
  correctedFile <- list.files(DirInOSData,pattern = "CSD_15_min")
  
  DirInSWE <- base::list.dirs(DirIn, full.names=TRUE, recursive=FALSE)
  DirInSWE <- DirInSWE[base::grepl('surfacewater-physical', base::basename(DirInSWE), fixed=TRUE)]
  DirInSWEdata <- if(base::length(DirInSWE) > 0){
    fs::path(DirInSWE[1], 'data')
  } else {
    character(0)
  }
  uncorrectedFile <- base::list.files(DirInSWEdata, pattern='EOS_1_min')
  
  # Read in CSD file if available
  if(length(correctedFile)>0){
    CSD_15_min  <-
      base::try(NEONprocIS.base::def.read.parq(paste(DirInOSData,correctedFile,sep = "/")))
    if (base::any(base::class(CSD_15_min) == 'try-error')) {
      # Generate error and stop execution
      log$error(base::paste0(DirInOSData,"/",correctedFile," is unreadable"))
      base::stop()
    }
  }else{
    CSD_15_min <- NULL
  }
  
  # Read in the WCH data if available - stashed locally from pachctl query ####
  if(length(uncorrectedFile)>0){
    EOS_1_min <- 
      base::try(NEONprocIS.base::def.read.parq(fs::path(DirInSWEdata, uncorrectedFile)))
    if (base::any(base::class(EOS_1_min) == 'try-error')) {
      # Generate error and stop execution
      log$error(base::paste0(DirInSWEdata,"/",uncorrectedFile," is unreadable"))
      base::stop()
    }
  }else{
    EOS_1_min <- NULL
  }

  # Format the publication table
  colHeaders <- c('startDateTime',
                  'endDateTime',
                  'stationHorizontalID',
                  'curveID',
                  'regressionID',
                  'stageContinuous',
                  'stageTotalUncert',
                  'dischargeContinuous',
                  'dischargeUpperParamUncert',
                  'dischargeLowerParamUncert',
                  'dischargeUpperRemnUncert',
                  'dischargeLowerRemnUncert',
                  'dischargeCorrectionApplied',
                  'dischargeGapFilledInterpolation',
                  'dischargeGapFilledConstant',
                  'dischargeGapFilledUSGS',
                  'dischargeCorrectedShiftPre',
                  'dischargeCorrectedShiftPost',
                  'waterColumnHeightContinuous',
                  'waterColumnHeightCorrectionApplied',
                  'waterColumnHeightGapFilledInterpolation',
                  'waterColumnHeightGapFilledConstant',
                  'waterColumnHeightGapFilledTransducer',
                  'waterColumnHeightGapFilledConductivity',
                  'waterColumnHeightCorrectedShiftPre',
                  'waterColumnHeightCorrectedShiftPost',
                  'waterColumnHeightNullFailQM',
                  'dischargeFinalQF')
  
  # Read in and filter files for output publication table 
  if(site!="TOMB"){
    #read in gaugeWaterColumnRegression
    gaugeWaterColumnRegression  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                      "NEON.DOM.SITE.DP1.00133.001.csd_gaugeWaterColumnRegression_pub.parquet",
                      sep = "/"),log = log),silent = FALSE)
    if (base::any(base::class(gaugeWaterColumnRegression) == 'try-error')) {
            # Generate error and stop execution
            log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP1.00133.001.csd_gaugeWaterColumnRegression_pub.parquet is unreadable"))
            base::stop()
          }
    regressionEndDay <- lubridate::floor_date(lubridate::ymd_hms(gaugeWaterColumnRegression$regressionEndDate, tz = "UTC"), unit = "day")
    gaugeWaterColumnRegressionPub <- gaugeWaterColumnRegression[base::which(regressionEndDay == startDate), ]

    # Read in gaugePressureRelationship
    gaugePressureRelationship  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                    "NEON.DOM.SITE.DP4.00133.001.sdrc_gaugePressureRelationship_pub.parquet",
                    sep = "/"),log = log),silent = FALSE)
    if (base::any(base::class(gaugePressureRelationship) == 'try-error')) {
      # Generate error and stop execution
      log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP4.00133.001.sdrc_gaugePressureRelationship_pub.parquet is unreadable"))
      base::stop()
    }
    gaugePressureEndDay <- lubridate::floor_date(lubridate::ymd_hms(gaugePressureRelationship$endDate, tz = "UTC"), unit = "day")
    gaugePressureRelationshipPub <- gaugePressureRelationship[gaugePressureEndDay >=startDate & gaugePressureEndDay < nextDate,]
    
    #read in constantBiasShift
    constantBiasShift  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                      "NEON.DOM.SITE.DP1.00133.001.csd_constantBiasShift_pub.parquet",
                      sep = "/"),log = log),silent = TRUE)
    if (base::any(base::class(constantBiasShift) == 'try-error')) {
      log$debug(base::paste0("No constantBiasShift_pub file found in ", DirInOSData, ". Continuing without it."))
    }else{
      constantBiasShiftEndDay <- lubridate::floor_date(lubridate::ymd_hms(constantBiasShift$endDate, tz = "UTC"), unit = "day")
      constantBiasShiftPub <- constantBiasShift[constantBiasShiftEndDay >=startDate & constantBiasShiftEndDay < nextDate,]
    }

    #read in gapFillingRegression
    gapFillingRegression  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                      "NEON.DOM.SITE.DP1.00133.001.csd_gapFillingRegression_pub.parquet",
                      sep = "/"),log = log),silent = TRUE)
    if (base::any(base::class(gapFillingRegression) == 'try-error')) {
      log$debug(base::paste0("No gapFillingRegression_pub file found in ", DirInOSData, ". Continuing without it."))
    }else{
      gapFillingRegressionEndDay <- lubridate::floor_date(lubridate::ymd_hms(gapFillingRegression$endDate, tz = "UTC"), unit = "day")
      gapFillingRegressionPub <- gapFillingRegression[gapFillingRegressionEndDay >=startDate & gapFillingRegressionEndDay < nextDate,]
    }

    #read in dataGapToFillMethodMapping
    dataGapToFillMethodMapping  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                      "NEON.DOM.SITE.DP1.00133.001.csd_dataGapToFillMethodMapping_pub.parquet",
                      sep = "/"),log = log),silent = TRUE)
    if (base::any(base::class(dataGapToFillMethodMapping) == 'try-error')) {
      log$debug(base::paste0("No dataGapToFillMethodMapping_pub file found in ", DirInOSData, ". Continuing without it."))
    }else{
      dataGapToFillMethodMappingEndDay <- lubridate::floor_date(lubridate::ymd_hms(dataGapToFillMethodMapping$endDate, tz = "UTC"), unit = "day")
      dataGapToFillMethodMappingPub <- dataGapToFillMethodMapping[dataGapToFillMethodMappingEndDay >=startDate & dataGapToFillMethodMappingEndDay < nextDate,]
    }

    ##write out filtered tables

    if(base::exists("gaugeWaterColumnRegressionPub", inherits = FALSE) && base::nrow(gaugeWaterColumnRegressionPub) > 0){
      write_gaugeWaterColumnRegressionPub <- try(NEONprocIS.base::def.wrte.parq(
        data = gaugeWaterColumnRegressionPub,
        NameFile = paste(DirOutData,
                        "NEON.DOM.SITE.DP1.00133.001.csd_gaugeWaterColumnRegression_pub.parquet",
                        sep = "/")
        ),silent=TRUE)
      if(inherits(write_gaugeWaterColumnRegressionPub,"try-error")){
        log$error(base::paste0("Failed to write gaugeWaterColumnRegressionPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_gaugeWaterColumnRegression_pub.parquet"))
      }else{
        log$debug(base::paste0("Successfully wrote gaugeWaterColumnRegressionPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_gaugeWaterColumnRegression_pub.parquet"))
      }
    }else{
      log$debug(base::paste0("No gaugeWaterColumnRegressionPub data ending on ", startDate, ". Continuing."))
    }

    if(base::exists("gaugePressureRelationshipPub", inherits = FALSE) && base::nrow(gaugePressureRelationshipPub) > 0){
      write_gaugePressureRelationshipPub <- try(NEONprocIS.base::def.wrte.parq(
        data = gaugePressureRelationshipPub,
        NameFile = paste(DirOutData,
                        "NEON.DOM.SITE.DP1.00133.001.sdrc_gaugePressureRelationship_pub.parquet",
                        sep = "/")
        ),silent=TRUE)
      if(inherits(write_gaugePressureRelationshipPub,"try-error")){
        log$error(base::paste0("Failed to write gaugePressureRelationshipPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.sdrc_gaugePressureRelationship_pub.parquet"))
      }else{
        log$debug(base::paste0("Successfully wrote gaugePressureRelationshipPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.sdrc_gaugePressureRelationship_pub.parquet"))
      }
    }else{
      log$debug(base::paste0("No gaugePressureRelationshipPub data ending on ", startDate, ". Continuing."))
    }

    if(base::exists("constantBiasShiftPub", inherits = FALSE) && base::nrow(constantBiasShiftPub) > 0){
      write_constantBiasShiftPub <- try(NEONprocIS.base::def.wrte.parq(
        data = constantBiasShiftPub,
        NameFile = paste(DirOutData,
                        "NEON.DOM.SITE.DP1.00133.001.csd_constantBiasShift_pub.parquet",
                        sep = "/")
        ),silent=TRUE)
      if(inherits(write_constantBiasShiftPub,"try-error")){
        log$error(base::paste0("Failed to write constantBiasShiftPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_constantBiasShift_pub.parquet"))
      }else{
        log$debug(base::paste0("Successfully wrote constantBiasShiftPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_constantBiasShift_pub.parquet"))
      }
    }else{
      log$debug(base::paste0("No constantBiasShiftPub data ending on ", startDate, ". Continuing."))
    }

    if(base::exists("gapFillingRegressionPub", inherits = FALSE) && base::nrow(gapFillingRegressionPub) > 0){
      write_gapFillingRegressionPub <- try(NEONprocIS.base::def.wrte.parq(
        data = gapFillingRegressionPub,
        NameFile = paste(DirOutData,
                        "NEON.DOM.SITE.DP1.00133.001.csd_gapFillingRegression_pub.parquet",
                        sep = "/")
        ),silent=TRUE)
      if(inherits(write_gapFillingRegressionPub,"try-error")){
        log$error(base::paste0("Failed to write gapFillingRegressionPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_gapFillingRegression_pub.parquet"))
      }else{
        log$debug(base::paste0("Successfully wrote gapFillingRegressionPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_gapFillingRegression_pub.parquet"))
      }
    }else{
      log$debug(base::paste0("No gapFillingRegressionPub data ending on ", startDate, ". Continuing."))
    }

    if(base::exists("dataGapToFillMethodMappingPub", inherits = FALSE) && base::nrow(dataGapToFillMethodMappingPub) > 0){
      write_dataGapToFillMethodMappingPub <- try(NEONprocIS.base::def.wrte.parq(
        data = dataGapToFillMethodMappingPub,
        NameFile = paste(DirOutData,
                        "NEON.DOM.SITE.DP1.00133.001.csd_dataGapToFillMethodMapping_pub.parquet",
                        sep = "/")
        ),silent=TRUE)
      if(inherits(write_dataGapToFillMethodMappingPub,"try-error")){
        log$error(base::paste0("Failed to write dataGapToFillMethodMappingPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_dataGapToFillMethodMapping_pub.parquet"))
      }else{
        log$debug(base::paste0("Successfully wrote dataGapToFillMethodMappingPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_dataGapToFillMethodMapping_pub.parquet"))
      }
    }else{
      log$debug(base::paste0("No dataGapToFillMethodMappingPub data ending on ", startDate, ". Continuing."))
    }
    
  }else{
    # Read in the gaugeWaterColumnRegression data - stashed local from pachctl query
    dischargeRegressionUSGS  <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                      "NEON.DOM.SITE.DP1.00133.001.csd_dischargeRegressionUSGS_pub.parquet",
                      sep = "/"),log = log),silent = FALSE)
    if (base::any(base::class(dischargeRegressionUSGS) == 'try-error')) {
      # Generate error and stop execution
      log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP1.00133.001.csd_dischargeRegressionUSGS_pub.parquet is unreadable"))
      base::stop()
    }
    
    dischargeRegressionUSGSEndDay <- lubridate::floor_date(lubridate::ymd_hms(dischargeRegressionUSGS$endDate, tz = "UTC"), unit = "day")
    dischargeRegressionUSGSPub <- dischargeRegressionUSGS[dischargeRegressionUSGSEndDay >=startDate & dischargeRegressionUSGSEndDay < nextDate,]
  }


  # Workflow for predicting uncorrected discharge ####
  if(length(EOS_1_min)>0 & length(CSD_15_min)==0){
    log$info(base::paste0("No CSD file exists. SWE file will be processed. FileName: ",uncorrectedFile))
    
    # Set constants
    secInDay <- 60*60*24
    secIn15min <- 60*15
    siteID <- substr(uncorrectedFile,23,26)
    qHOR <- substr(uncorrectedFile,27,29)
    startDate <- as.POSIXct(substr(uncorrectedFile,34,43),tz="UTC")
    endDate <- startDate+secInDay-secIn15min
    siteID_os <- ifelse(qHOR=="150","TKIN",ifelse(qHOR=="160","TKOT",siteID))
    siteID_surveyLoc <- ifelse(qHOR=="150","inflow",ifelse(qHOR=="160","outflow",siteID))

    # Workflow for modelling discharge using BaM
    if(site!="TOMB"){ 
      # Set paths and parse configuration files ####
      dirConfig <- paste0(DirBaM,"/BaM_BaRatin/")
      nameRegex <- "^\"|\" .*"
      configRegex <- "^\'|\' .*"
      predRegex <- "[0-9]{1,}"
      Config_BaM <- readLines(paste0(DirBaM,"/Config_BaM.txt"))
      
      RunOptionsName <- gsub(nameRegex,"",
                            Config_BaM[2])
      ModelName <- gsub(nameRegex,"",
                        Config_BaM[3])
      ControlMatrixName <- gsub(nameRegex,"",
                                Config_BaM[4])
      DataName <- gsub(nameRegex,"",
                      Config_BaM[5])
      cookedMCMCName <- gsub(nameRegex,"",
                            readLines(paste0(dirConfig,
                                              gsub(nameRegex,"",
                                                  Config_BaM[8])))[1])
      PredMasterName <- gsub(nameRegex,"",
                            Config_BaM[11])
      ConfigPredictions <- readLines(paste0(dirConfig,PredMasterName))
      Config_Pred_Maxpost <- readLines(paste0(dirConfig,
                                              gsub(configRegex,"",
                                                  ConfigPredictions[2])))
      Config_Pred_hU <- readLines(paste0(dirConfig,
                                        gsub(configRegex,"",
                                              ConfigPredictions[3])))
      Config_Pred_TotalU <- readLines(paste0(dirConfig,
                                            gsub(configRegex,"",
                                                  ConfigPredictions[4])))
      stageSeries <- gsub(configRegex,"",
                          Config_Pred_Maxpost[1])
      stageSpaghettis <- gsub(configRegex,"",
                              Config_Pred_hU[1])
      QMaxpostSpagName <- gsub(configRegex,"",
                              Config_Pred_Maxpost[7])
      QGaugeUncSpagName <- gsub(configRegex,"",
                                Config_Pred_hU[7])
      QGaugeUncEnvName <- gsub(configRegex,"",
                              Config_Pred_hU[10])
      QTotalUncSpagName <- gsub(configRegex,"",
                                Config_Pred_TotalU[7])
      QTotalUncEnvName <- gsub(configRegex,"",
                              Config_Pred_TotalU[10])
      dataPath <- gsub(configRegex,"",
                      readLines(paste0(dirConfig,DataName))[1])
      
      # Average to 15 minute WCH data ####
      EOS_1_min_sum <- EOS_1_min%>%
        dplyr::mutate(intervalStart=lubridate::floor_date(startDateTime,"15 mins"))%>%
        dplyr::group_by(intervalStart)%>%
        dplyr::summarise(wchMean=mean(surfacewaterColumnHeight,
                                      na.rm=T),
                        wchNumPts=sum(!is.na(surfacewaterColumnHeight)),
                        wchNonSysUncert=mean(surfacewaterColumnNonSysUncert,
                                              na.rm=T),
                        wchFinalQF=sum(surfacewaterColumnHeightFinalQF,
                                        na.rm=T)/n()*100,
                        wchFinalQFSciRvw=sum(surfacewaterColumnHeightFinalQFSciRvw,
                                              na.rm=T)/n()*100
        )%>%
        dplyr::mutate(dplyr::across(dplyr::everything(), ~ replace(., is.nan(.), NA)))
      
      
      CSD_15_min <- data.frame(matrix(data=NA,
                                      nrow=nrow(EOS_1_min_sum),
                                      ncol=length(colHeaders)))
      names(CSD_15_min) <- colHeaders
      CSD_15_min$startDateTime <- EOS_1_min_sum$intervalStart
      CSD_15_min$endDateTime <- EOS_1_min_sum$intervalStart+secIn15min
      CSD_15_min$stationHorizontalID <- qHOR
      
      # Non-NA EOS_1_min surfacewaterColumnHeight data?
      if(length(which(!is.na(EOS_1_min$surfacewaterColumnHeight))) > 0){
        # Determine if modeling with a current or previous regression ####
        # Check if there is a regression available 
        regAvailable <- any(grepl(siteID_os,gaugeWaterColumnRegression$regressionID)
                            &((gaugeWaterColumnRegression$regressionStartDate<=startDate
                              &gaugeWaterColumnRegression$regressionEndDate>=endDate)
                              |(gaugeWaterColumnRegression$regressionStartDate<=startDate
                                &gaugeWaterColumnRegression$regressionEndDate>=startDate)
                              |(gaugeWaterColumnRegression$regressionStartDate<=endDate
                                &gaugeWaterColumnRegression$regressionEndDate>=endDate)
                              )
                            )
        if(regAvailable){
          # If yes, subset to that regression
          gaugeWaterColumnRegression <- gaugeWaterColumnRegression[
            grepl(siteID_os,gaugeWaterColumnRegression$regressionID)
            &((gaugeWaterColumnRegression$regressionStartDate<=startDate
              &gaugeWaterColumnRegression$regressionEndDate>=endDate)
              |(gaugeWaterColumnRegression$regressionStartDate<=startDate
                &gaugeWaterColumnRegression$regressionEndDate>=startDate)
              |(gaugeWaterColumnRegression$regressionStartDate<=endDate
                &gaugeWaterColumnRegression$regressionEndDate>=endDate)
            ),
          ]
        }else{
          # If no, subset to most recent regression
          siteRegIDs <- gaugeWaterColumnRegression$regressionID[
            grepl(siteID_os,gaugeWaterColumnRegression$regressionID)
          ]
          if(length(siteRegIDs) == 0){
            log$error(base::paste0("No gaugeWaterColumnRegression records found for ", siteID_os,
                                   " in ", DirInOSData, ". Cannot model stage."))
            base::stop()
          }
          prevReg <- max(siteRegIDs)
          gaugeWaterColumnRegression <- gaugeWaterColumnRegression[
            gaugeWaterColumnRegression$regressionID==prevReg,
          ]
        }
        gaugeWaterColumnRegression$regressionStartDate <- as.POSIXct(gaugeWaterColumnRegression$regressionStartDate,
                                                                    tz="UTC")
        gaugeWaterColumnRegression$regressionEndDate <- as.POSIXct(gaugeWaterColumnRegression$regressionEndDate,
                                                                  tz="UTC")
        regID <- gaugeWaterColumnRegression$regressionID
        
        EOS_1_min_sum$regressionID <- NA
        EOS_1_min_sum$calcStage <- NA
        EOS_1_min_sum$stageUnc <- NA
        for(r in seq_along(regID)){
          currReg <- gaugeWaterColumnRegression[r,]
          # Model stage and estimate systematic uncertainty ####       
          
          gaugePress <- gaugePressureRelationship[
            gaugePressureRelationship$regressionID==currReg$regressionID,
          ]
          gaugePress$endDate <- as.POSIXct(gaugePress$endDate,
                                          tz="UTC",
                                          format="%Y-%m-%dT%H:%M:%SZ")
          
          # Predict model fit between stage and water column height
          gaugePress_model <- lm(gaugeHeight~calcWaterColumnHeight,
                                data=gaugePress)
          if(regAvailable){
            xsub <- which(EOS_1_min_sum$intervalStart>=currReg$regressionStartDate
                          &EOS_1_min_sum$intervalStart<=currReg$regressionEndDate)
          }else{
            xsub <- seq_len(nrow(EOS_1_min_sum))
          }
          EOS_1_min_sum$regressionID[xsub] <- currReg$regressionID
          gaugePress_model_fit <- data.frame(
            stats::predict(
              gaugePress_model,
              newdata = data.frame(calcWaterColumnHeight=EOS_1_min_sum$wchMean[xsub]),
              interval = "confidence"))
          gaugePress_model_fit$unc <- gaugePress_model_fit$upr-gaugePress_model_fit$fit
          
          # Add modeled stage to data
          EOS_1_min_sum$calcStage[xsub] <- gaugePress_model_fit$fit
          
          # Sum systematic and nonsystematic uncertainty and add to data
          EOS_1_min_sum$stageUnc[xsub] <- EOS_1_min_sum$wchNonSysUncert[xsub]+gaugePress_model_fit$unc
        }
        
        # Add discharge fields to data ####
        EOS_1_min_sum$curveID <- NA
        EOS_1_min_sum$csd <- NA
        EOS_1_min_sum$uprPara <- NA
        EOS_1_min_sum$lwrPara <- NA
        EOS_1_min_sum$uprRemn <- NA
        EOS_1_min_sum$lwrRemn <- NA
        
        # Determine if modeling with a current or previous rating curve ####
        
        # Read in the curveIdentification data - stashed locally from pachctl query
        curveIdentification <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                          "NEON.DOM.SITE.DP1.00133.001.sdrc_curveIdentification_pub.parquet",
                          sep = "/"),log = log),silent = FALSE)
        if (base::any(base::class(curveIdentification) == 'try-error')) {
          # Generate error and stop execution
          log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP1.00133.001.sdrc_curveIdentification_pub.parquet is unreadable"))
          base::stop()
        }

        # Check if there is a curve available 
        curveAvailable <- any(grepl(siteID_os,curveIdentification$curveID)
                              &((curveIdentification$curveStartDate<=startDate
                                &curveIdentification$curveEndDate>=endDate)
                                |(curveIdentification$curveStartDate<=startDate
                                  &curveIdentification$curveEndDate>=startDate)
                                |(curveIdentification$curveStartDate<=endDate
                                  &curveIdentification$curveEndDate>=endDate)
                                )
                              )
        if(curveAvailable){
          # If yes, subset to that curve
          curveIdentification <- curveIdentification[
            grepl(siteID_os,curveIdentification$curveID)
            &((curveIdentification$curveStartDate<=startDate
              &curveIdentification$curveEndDate>=endDate)
              |(curveIdentification$curveStartDate<=startDate
                &curveIdentification$curveEndDate>=startDate)
              |(curveIdentification$curveStartDate<=endDate
                &curveIdentification$curveEndDate>=endDate)
            ),
          ]
        }else{
          # If no, subset to most recent curve
          siteCurveIDs <- curveIdentification$curveID[
            grepl(siteID_os,curveIdentification$curveID)
          ]
          if(length(siteCurveIDs) == 0){
            log$error(base::paste0("No curveIdentification records found for ", siteID_os,
                                   " in ", DirInOSData, ". Cannot model discharge."))
            base::stop()
          }
          prevCurve <- max(siteCurveIDs)
          curveIdentification <- curveIdentification[
            curveIdentification$curveID==prevCurve,
          ]
        }
        curveIdentification$curveStartDate <- as.POSIXct(curveIdentification$curveStartDate,
                                                        tz="UTC")
        curveIdentification$curveEndDate <- as.POSIXct(curveIdentification$curveEndDate,
                                                      tz="UTC")
        curveID <- curveIdentification$curveID
        
        for(c in seq_along(curveID)){
          # c=1
          currCurve <- curveIdentification[c,]
          # Configure priors for BaM! predictive model ####
          
          # Read in the controlInfo data - stashed locally from pachctl query
          surveyDate <- as.Date(currCurve$controlSurveyEndDateTime)
          controlInfo <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                          "NEON.DOM.SITE.DP1.00133.001.sdrc_controlInfo_pub.parquet",
                          sep = "/"),log = log),silent = FALSE)
          if (base::any(base::class(controlInfo) == 'try-error')) {
            # Generate error and stop execution
            log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP1.00133.001.sdrc_controlInfo_pub.parquet is unreadable"))
            base::stop()
          }
          controlInfo <- controlInfo[
            grepl(siteID_surveyLoc, controlInfo$namedLocation)
            &as.Date(controlInfo$endDate)==surveyDate,
          ]
          # Read in the priorParameters data - stashed locally from pachctl query
          priorParameters <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                          "NEON.DOM.SITE.DP1.00133.001.sdrc_priorParameters_pub.parquet",
                          sep = "/"),log = log),silent = FALSE)
          if (base::any(base::class(priorParameters) == 'try-error')) {
            # Generate error and stop execution
            log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP1.00133.001.sdrc_priorParameters_pub.parquet is unreadable"))
            base::stop()
          }
          priorParameters <- priorParameters[
            grepl(siteID_surveyLoc, priorParameters$namedLocation)
            &as.Date(priorParameters$endDate)==surveyDate,
          ]
          
          # Configure model run
          RunOptionsPath = paste0(dirConfig,RunOptionsName)
          RunOptions <- readLines(RunOptionsPath)
          RunOptions[1] <- gsub("\\.true\\.",".false.",RunOptions[1])
          RunOptions[2] <- gsub("\\.true\\.",".false.",RunOptions[2])
          RunOptions[3] <- gsub("\\.true\\.",".false.",RunOptions[3])
          RunOptions[4] <- gsub("\\.false\\.",".true.",RunOptions[4])
          writeLines(RunOptions, RunOptionsPath)
          
          # Write out control activation state
          controlMatrixPath <- paste0(dirConfig, ControlMatrixName)
          priorParamsPath <- paste0(dirConfig, ModelName)
          numCtrls <- nrow(priorParameters)
          Config_ControlMatrix <- matrix(data=NA, nrow = numCtrls, ncol = numCtrls)
          for(rw in 1:numCtrls){
            for(cl in 1:numCtrls){
              Config_ControlMatrix[rw,cl] <- controlInfo$controlActivationState[
                controlInfo$controlNumber == cl & controlInfo$segmentNumber == rw
              ]
            }
          }
          
          write.table(Config_ControlMatrix, controlMatrixPath, 
                      row.names = F, col.names = F)
          
          
          # Write out hydraulic control configurations
          Config_Model <- matrix(data = NA, nrow = (4 + 12*numCtrls))
          Config_Model[1] <- '"BaRatin"'
          Config_Model[2:3] <- 1
          Config_Model[4] <- 3 * numCtrls
          for(j in 1:numCtrls){
            offset <- (j-1)*12
            #Divide by two and round to three places after the decimal
            kUnc <- format(
              priorParameters$priorActivationStageUnc[
                priorParameters$controlNumber == j
              ]/1.96, 
              digits = 3)
            aUnc <- format(
              priorParameters$priorCoefficientUnc[
                priorParameters$controlNumber == j
              ]/1.96,
              digits = 3)
            cUnc <- format(priorParameters$priorExponentUnc[
              priorParameters$controlNumber == j
            ]/1.96,
            digits = 3)
            Config_Model[offset+5] <- paste0('"k', j, '"')
            Config_Model[offset+6] <- priorParameters$priorActivationStage[
              priorParameters$controlNumber == j
            ]
            Config_Model[offset+7] <- "'Gaussian'"
            Config_Model[offset+8] <- paste(
              priorParameters$priorActivationStage[priorParameters$controlNumber == j],
              as.character(kUnc),
              sep = ",")
            Config_Model[offset+9] <- paste0('"a', j, '"')
            Config_Model[offset+10] <- priorParameters$priorCoefficient[
              priorParameters$controlNumber == j
            ]
            Config_Model[offset+11] <- "'Gaussian'"
            Config_Model[offset+12] <- paste(
              priorParameters$priorCoefficient[priorParameters$controlNumber == j],
              as.character(aUnc),
              sep = ",")
            Config_Model[offset+13] <- paste0('"c', j, '"')
            Config_Model[offset+14] <- priorParameters$priorExponent[
              priorParameters$controlNumber == j
            ]
            Config_Model[offset+15] <- "'Gaussian'"
            Config_Model[offset+16] <- paste(
              priorParameters$priorExponent[priorParameters$controlNumber == j],
              as.character(cUnc),
              sep = ",")
          }
          write.table(Config_Model, priorParamsPath, row.names = F, col.names = F, quote = F)
          
          # Configure gaugings for BaM! predictive model ####
          
          # Read in the priorParameters data - stashed locally from pachctl query      
          gaugeDischargeMeas <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                          "NEON.DOM.SITE.DP4.00133.001.sdrc_gaugeDischargeMeas_pub.parquet",
                          sep = "/"),log = log),silent = FALSE)
          if (base::any(base::class(gaugeDischargeMeas) == 'try-error')) {
            # Generate error and stop execution
            log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP4.00133.001.sdrc_gaugeDischargeMeas_pub.parquet is unreadable"))
            base::stop()
          }
          gaugeDischargeMeas <- gaugeDischargeMeas[
            gaugeDischargeMeas$curveID==currCurve$curveID,
          ]
          
          # Reconfigure the gaugings data table
          gaugeDischargeMeas <- gaugeDischargeMeas[
            ,c("gaugeHeight","gaugeHeightUnc","streamDischarge","streamDischargeUnc")
          ]
          names(gaugeDischargeMeas) <- c("H","uH","Q","uQ")
          gaugeDischargeMeas$bH <- 0.00
          gaugeDischargeMeas$bHindx <- 0.00
          gaugeDischargeMeas$bQ <- 0.00
          gaugeDischargeMeas$bQindx <- 0.00
          gaugeDischargeMeas$uQ <- gaugeDischargeMeas$uQ*1.96
          gagNam <- c('H','uH','bH','bHindx','Q','uQ','bQ','bQindx')
          gaugeDischargeMeas <- gaugeDischargeMeas[,gagNam]
          
          # Write out configured gaugings from transition output
          write.table(gaugeDischargeMeas,
                      paste0(dirConfig,"data/Gaugings.txt"),
                      sep = "\t",
                      row.names = F,
                      quote = F)
          
          # Write configuration files
          Config_Data <- readLines(paste0(dirConfig, DataName))
          Config_Data[3] <- gsub("[0-9]{1,6}",nrow(gaugeDischargeMeas),Config_Data[3])
          writeLines(Config_Data, paste0(dirConfig, DataName))
          
          # Configure spaghettis for BaM! predictive model ####
          
          # Read in the priorParameters data - stashed locally from pachctl query
          sampledParameters <- base::try(NEONprocIS.base::def.read.parq(NameFile = base::paste(DirInOSData,
                          "NEON.DOM.SITE.DP4.00133.001.sdrc_sampledParameters_pub.parquet",
                          sep = "/"),log = log),silent = FALSE)
          if (base::any(base::class(sampledParameters) == 'try-error')) {
            # Generate error and stop execution
            log$error(base::paste0(DirInOSData,"/NEON.DOM.SITE.DP4.00133.001.sdrc_sampledParameters_pub.parquet is unreadable"))
            base::stop()
          }
          sampledParameters <- sampledParameters[
            sampledParameters$curveID==currCurve$curveID,
          ]
          
          # Configure spaghettis
          spagOutPath <- paste0(dirConfig,cookedMCMCName)
          numCtrls <- unique(sampledParameters$controlNumber)
          numCtrls <- seq(along = numCtrls)
          ctrlNames <- rep(NA,(length(numCtrls)*3))
          offsetNames <- rep(NA,length(numCtrls))
          for(i in seq(along = numCtrls)){
            ctrlNames[1+(i-1)*3] <- paste0("k",numCtrls[i])
            ctrlNames[2+(i-1)*3] <- paste0("a",numCtrls[i])
            ctrlNames[3+(i-1)*3] <- paste0("c",numCtrls[i])
            offsetNames[i] <- paste0("b",numCtrls[i])
          }
          spag_Names <- c(
            ctrlNames,
            'gamma1',
            'gamma2',
            'LogPost',
            offsetNames
          )
          outputDF <- data.frame(
            matrix(
              data=NA,
              ncol=length(spag_Names), 
              nrow=(length(sampledParameters$controlNumber)/length(numCtrls))
              )
            )
          names(outputDF) <- spag_Names
          matchOnSpag <- unique(sampledParameters$parameterNumber)
          for(i in seq(along = matchOnSpag)){
            currSpag <- matchOnSpag[i]
            loopSpagData <- sampledParameters[
              sampledParameters$parameterNumber == currSpag,
            ]
            #Ones that are shared for all controls
            outputDF$gamma1[i] <- unique(loopSpagData$spagGamma1)
            outputDF$gamma2[i] <- unique(loopSpagData$spagGamma2)
            outputDF$LogPost[i] <- unique(loopSpagData$spagLogPost)
            #Converting from long to wide
            for(j in seq(along = numCtrls)){
              currCtrl <- as.character(j)
              outputDF[
                i,which(names(outputDF) == paste0("k",currCtrl))
              ] <- loopSpagData$spagActivationStage[
                loopSpagData$controlNumber == currCtrl
              ] #k
              outputDF[
                i,which(names(outputDF) == paste0("a",currCtrl))
              ] <- loopSpagData$spagCoefficient[
                loopSpagData$controlNumber == currCtrl
              ] #a
              outputDF[
                i,which(names(outputDF) == paste0("c",currCtrl))
              ] <- loopSpagData$spagExponent[
                loopSpagData$controlNumber == currCtrl
              ] #c
              #Count from the end for this one
              outputDF[
                i,which(names(outputDF) == paste0("b",currCtrl))
              ] <-loopSpagData$spagZeroFlowOffset[
                loopSpagData$controlNumber == currCtrl
              ] #b
            }
          }
          #Format data
          txt.fmt.MCMC.cooked <- function(inputNum){
            finalCharLength <- 15
            sciNotationLength <- 4 #Format as E+## or E-##
            expLength <- 2 #Length of exponent characters
            
            inputNum <- as.numeric(inputNum)
            inputFact <- 0
            while(!(abs(inputNum)<1
                    &abs(inputNum) >0.09999999)
                  &abs(inputNum) != 1){
              if(abs(inputNum) > 1){
                inputNum <- inputNum/10
                inputFact <- inputFact + 1
              }else{
                inputNum <- inputNum*10
                inputFact <- inputFact - 1
              }
            }
            #Test whether + or -
            if(inputFact<0){
              sign<-"-"
              inputFact <- abs(inputFact)
            }else{
              sign<-"+"
            }
            #Add 0 in front of sci notation exponent if needed
            if(nchar(inputFact)<expLength){inputFact <- paste0("0",inputFact)}

            #Round off floating-point noise so nchar stays within the allotted width
            inputNum <- format(
              round(inputNum, digits = finalCharLength - sciNotationLength - 2),
              scientific = FALSE,
              trim = TRUE
            )
            
            #Final formatting
            numSpaces <- max(finalCharLength - sciNotationLength - nchar(inputNum), 0)
            spaces <- paste(rep(" ", numSpaces), collapse = "")
            outputNum <- paste0(spaces,inputNum,"E",sign,inputFact)
            return(outputNum)
          }
          outputDF <- apply(outputDF,c(1,2),txt.fmt.MCMC.cooked)
          #Format names
          colnames(outputDF) <- format(colnames(outputDF), trim = F, width = 15)
          write.table(outputDF, spagOutPath, row.names = F, quote = F, sep = "")
      
          # Write out the single spaghetti for the maxPost timeseries
          # Need to remove any NAs introduced during regularization
          if(curveAvailable){
            actualDataIdx <- which(!is.na(EOS_1_min_sum$calcStage)
                                  &EOS_1_min_sum$intervalStart>=currCurve$curveStartDate
                                  &EOS_1_min_sum$intervalStart<=currCurve$curveEndDate)
          }else{
            actualDataIdx <- which(!is.na(EOS_1_min_sum$calcStage))
          }
          dataForBaM <- EOS_1_min_sum$calcStage[actualDataIdx]
          write.table(dataForBaM,
                      paste0(dirConfig,"data/Ht.txt"),
                      sep = "\t",
                      row.names = F,
                      col.names = F)
          
          # Write out the set of spaghetti for the hu and Totalu
          numSpag <- as.numeric(gsub(" {1,}!.*","",Config_Pred_TotalU[3]))
          kMean <- dataForBaM
          kStd <- EOS_1_min_sum$stageUnc[actualDataIdx]
          #Need to loop through these to the whole list
          stage_noisy <- matrix(NA, ncol = numSpag, nrow = length(dataForBaM))
          if(length(dataForBaM) > 0){
            for(j in seq_along(dataForBaM)){
              stage_noisy[j,] <- rnorm(numSpag,mean = kMean[j],sd = kStd[j])
            }
          }      
          #Write out the "noisy" file
          write.table(stage_noisy,
                      paste0(dirConfig,"data/Ht_noisy.txt"),
                      sep = "\t",
                      row.names = F,
                      col.names = F)
          
          # Update number of observations for each of the prediction files
          Config_Pred_Maxpost[2] <- gsub(predRegex,length(dataForBaM),
                                        Config_Pred_Maxpost[2])
          writeLines(Config_Pred_Maxpost,paste0(dirConfig,
                                                gsub(configRegex,"",
                                                    ConfigPredictions[2])))
          Config_Pred_hU[2] <- gsub(predRegex,length(dataForBaM),
                                    Config_Pred_hU[2])
          writeLines(Config_Pred_hU,paste0(dirConfig,
                                          gsub(configRegex,"",
                                                ConfigPredictions[3])))
          Config_Pred_TotalU[2] <- gsub(predRegex,length(dataForBaM),
                                        Config_Pred_TotalU[2])
          writeLines(Config_Pred_TotalU,paste0(dirConfig,
                                              gsub(configRegex,"",
                                                    ConfigPredictions[4])))
          
          if(length(dataForBaM) > 0){
            # Run BaM! - prediction mode ####
            tryCatch({
              bamExe <- fs::path(DirBaM, "BaM")
              if (!file.exists(bamExe)) {
                log$error(base::paste0("BaM executable not found at: ", bamExe))
                base::stop()
              }
              Sys.chmod(paths = bamExe, mode = "0755")
              oldWd <- getwd()
              on.exit(setwd(oldWd), add = TRUE)
              setwd(DirBaM)
              exitCode <- system2("./BaM") # Linux executable
              setwd(oldWd)
              if (!identical(exitCode, 0L)) {
                log$error(base::paste0("BaM exited with non-zero status: ", exitCode,
                                      ". Executable path: ", bamExe))
                base::stop()
              }
            }, error = function(e){
              log$error(base::paste0("Error running BaM: ", e$message))
              base::stop()
            })

            # Read in and format model outputs ####
            Qt_Maxpost_spag <- read.table(paste0(dirConfig,QMaxpostSpagName),
                                          header = F)
            Qt_hU_env <- read.table(paste0(dirConfig,QGaugeUncEnvName),
                                    header = T)
            Qt_TotalU_env <- read.table(paste0(dirConfig,QTotalUncEnvName),
                                        header = T)
            # Add discharge values to data in liters per second ####
            EOS_1_min_sum$csd[actualDataIdx] <- Qt_Maxpost_spag$V1*1000
            EOS_1_min_sum$uprPara[actualDataIdx] <- Qt_hU_env$q97.5*1000
            EOS_1_min_sum$lwrPara[actualDataIdx] <- Qt_hU_env$q2.5*1000
            EOS_1_min_sum$uprRemn[actualDataIdx] <- Qt_TotalU_env$q97.5*1000
            EOS_1_min_sum$uprRemn[EOS_1_min_sum$uprRemn<0] <- 0
            EOS_1_min_sum$lwrRemn[actualDataIdx] <- Qt_TotalU_env$q2.5*1000
            EOS_1_min_sum$lwrRemn[EOS_1_min_sum$lwrRemn<0] <- 0
          } 
          EOS_1_min_sum$curveID[actualDataIdx] <- currCurve$curveID
        }  
            
        CSD_15_min$curveID <- EOS_1_min_sum$curveID
        CSD_15_min$regressionID <- EOS_1_min_sum$regressionID
        CSD_15_min$waterColumnHeightContinuous <- EOS_1_min_sum$wchMean
        CSD_15_min$stageContinuous <- EOS_1_min_sum$calcStage
        CSD_15_min$stageTotalUncert <- EOS_1_min_sum$stageUnc
        CSD_15_min$dischargeContinuous <- EOS_1_min_sum$csd
        CSD_15_min$dischargeUpperParamUncert <- EOS_1_min_sum$uprPara
        CSD_15_min$dischargeLowerParamUncert <- EOS_1_min_sum$lwrPara
        CSD_15_min$dischargeUpperRemnUncert <- EOS_1_min_sum$uprRemn
        CSD_15_min$dischargeLowerRemnUncert <- EOS_1_min_sum$lwrRemn
        CSD_15_min$waterColumnHeightNullFailQM <- (15-EOS_1_min_sum$wchNumPts)/15*100
        CSD_15_min$dischargeFinalQF <- ifelse(is.na(CSD_15_min$dischargeContinuous),1,0)
        CSD_15_min$regressionID[is.na(CSD_15_min$waterColumnHeightContinuous)] <- NA
      }else{
        log$info(paste0("All EOS_1_min surfacewaterColumnHeight values are NA for ", DirIn))
        CSD_15_min$waterColumnHeightNullFailQM <- 100
        CSD_15_min$dischargeFinalQF <- 1
      }     
      
      # Generate output file name for CSD_15_min data
      outFileName <- gsub("surfacewater-physical","l4discharge",uncorrectedFile)
      outFileName <- gsub("EOS_1_min_001","CSD_15_min_015",outFileName)
    }else{
      # Workflow for publishing USGS discharge at TOMB
      usgsParameterCode <- "00060"  # Discharge in cfs
      secondsInDay <- 60*60*24
      isDateFormat <- "%Y-%m-%dT%H:%M:%S.000Z"
      convCFStoLPS <- 28.316847
      
      # Check if there is a regression available 
      regAvailable <- base::any(base::grepl(siteID_os,dischargeRegressionUSGS$usgsDischargeRegID)
                          &((dischargeRegressionUSGS$usgsDischargeRegStartDate<=startDate
                            &dischargeRegressionUSGS$usgsDischargeRegEndDate>=endDate)
                            |(dischargeRegressionUSGS$usgsDischargeRegStartDate<=startDate
                              &dischargeRegressionUSGS$usgsDischargeRegEndDate>=startDate)
                            |(dischargeRegressionUSGS$usgsDischargeRegStartDate<=endDate
                              &dischargeRegressionUSGS$usgsDischargeRegEndDate>=endDate)
                            )
                          )
      if(regAvailable){
        # If yes, subset to that regression
        dischargeRegressionUSGS <- dischargeRegressionUSGS[
          base::grepl(siteID_os,dischargeRegressionUSGS$usgsDischargeRegID)
          &((dischargeRegressionUSGS$usgsDischargeRegStartDate<=startDate
            &dischargeRegressionUSGS$usgsDischargeRegEndDate>=endDate)
            |(dischargeRegressionUSGS$usgsDischargeRegStartDate<=startDate
              &dischargeRegressionUSGS$usgsDischargeRegEndDate>=startDate)
            |(dischargeRegressionUSGS$usgsDischargeRegStartDate<=endDate
              &dischargeRegressionUSGS$usgsDischargeRegEndDate>=endDate)
          ),
        ]
      }else{
        # If no, subset to most recent regression
        siteRegIDs <- dischargeRegressionUSGS$usgsDischargeRegID[
          base::grepl(siteID_os,dischargeRegressionUSGS$usgsDischargeRegID)
        ]
        if(base::length(siteRegIDs) == 0){
          log$error(base::paste0("No dischargeRegressionUSGS records found for ", siteID_os,
                                 " in ", DirInOSData, ". Cannot derive USGS discharge."))
          base::stop()
        }
        prevReg <- base::max(siteRegIDs)
        dischargeRegressionUSGS <- dischargeRegressionUSGS[
          dischargeRegressionUSGS$usgsDischargeRegID==prevReg,
        ]
      }
      dischargeRegressionUSGS$usgsDischargeRegStartDate <- base::as.POSIXct(
        dischargeRegressionUSGS$usgsDischargeRegStartDate,
        tz="UTC")
      dischargeRegressionUSGS$usgsDischargeRegEndDate <- base::as.POSIXct(
        dischargeRegressionUSGS$usgsDischargeRegEndDate,
        tz="UTC")
      regID <- dischargeRegressionUSGS$usgsDischargeRegID[1]

      dischargeRegressionUSGS$usgsDischargeRegSlope <- base::as.numeric(dischargeRegressionUSGS$usgsDischargeRegSlope)
      dischargeRegressionUSGS$usgsDischargeRegSlopeSE <- base::as.numeric(dischargeRegressionUSGS$usgsDischargeRegSlopeSE)
      dischargeRegressionUSGS$usgsDischargeRegIntercept <- base::as.numeric(dischargeRegressionUSGS$usgsDischargeRegIntercept)
      dischargeRegressionUSGS$usgsDischargeRegInterceptSE <- base::as.numeric(dischargeRegressionUSGS$usgsDischargeRegInterceptSE)

      # Pull USGS data for the USGS site number listed in the regression data
      usgsSiteNumber <- base::unique(dischargeRegressionUSGS$usgsSiteNumber)
      if(base::nchar(usgsSiteNumber)!=8){
        usgsSiteNumber <- base::paste0("0",usgsSiteNumber)
      }
      usgsData <- try(dataRetrieval::read_waterdata_continuous(
        monitoring_location_id = base::paste0("USGS-",usgsSiteNumber),
        parameter_code = usgsParameterCode,
        time = c(startDate-secondsInDay,
                 endDate+secondsInDay)),
        silent=TRUE)
      # Round to whole seconds; sub-ms precision cannot be cast to the output's ms timestamp
      downloadDate <- lubridate::round_date(lubridate::with_tz(base::Sys.time(), tzone = "UTC"), unit = "second")

      # Error handling if the GET was unsuccessful
      if(base::isTRUE(base::attr(usgsData, "class") == "try-error")){
        # Generate error and stop execution
        log$error("USGS discharge data could not be retrieved.")
        base::stop()
      }else{
        
      }     

      # Subset to the data for this search interval
      usgsData <- usgsData[
        usgsData$time>=startDate&usgsData$time<=endDate,
      ]

      # Error handling If there are 0 records
      if(base::nrow(usgsData)<1){
        log$info(paste0("Zero (0) USGS discharge data records retrieved for ",siteID," on ", startDate))
        base::return()
      }else{
        # Write the dischargeRegressionUSGSPub data to a parquet file if it exists and has rows
        if(base::exists("dischargeRegressionUSGSPub", inherits = FALSE) && base::nrow(dischargeRegressionUSGSPub) > 0){
          write_dischargeRegressionUSGSPub <- try(NEONprocIS.base::def.wrte.parq(
            data = dischargeRegressionUSGSPub,
            NameFile = paste(DirOutData,
                            "NEON.DOM.SITE.DP1.00133.001.csd_dischargeRegressionUSGS_pub.parquet",
                            sep = "/")
            ),silent=TRUE)
          if(inherits(write_dischargeRegressionUSGSPub,"try-error")){
            log$error(base::paste0("Failed to write dischargeRegressionUSGSPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_dischargeRegressionUSGS_pub.parquet"))
          }else{
            log$debug(base::paste0("Successfully wrote dischargeRegressionUSGSPub file: ", DirOutData,"/NEON.DOM.SITE.DP1.00133.001.csd_dischargeRegressionUSGS_pub.parquet"))
          }
        }else{
          log$debug(base::paste0("No dischargeRegressionUSGSPub data ending on ", startDate, ". Continuing."))
        }

        #Generate the publication table format
        continuousDischargeUSGS_names <- c("startDate",
                                          "endDate",
                                          "siteID",
                                          "stationHorizontalID",
                                          "namedLocation",
                                          "usgsSiteNumber",                                         
                                          "usgsDischargeRegID",
                                          "usgsDischarge",
                                          "regressionDerivedDischarge",
                                          "withRegressionUncQLower2Std",
                                          "withRegressionUncQUpper2Std",
                                          "withRegressionUncQLower1Std",
                                          "withRegressionUncQUpper1Std",
                                          "usgsDownloadDate",
                                          "usgsValueQualCode",
                                          "dischargeFinalQF")
        csd_continuousDischargeUSGS_pub <- base::data.frame(
          base::matrix(data = NA,
                ncol = base::length(continuousDischargeUSGS_names),
                nrow = base::nrow(usgsData)))
        base::names(csd_continuousDischargeUSGS_pub) <- continuousDischargeUSGS_names

        #Populate the publication table with the metadata and USGS data
        csd_continuousDischargeUSGS_pub$siteID <- siteID
        csd_continuousDischargeUSGS_pub$stationHorizontalID <- qHOR
        csd_continuousDischargeUSGS_pub$namedLocation <- siteID
        csd_continuousDischargeUSGS_pub$usgsSiteNumber <- usgsSiteNumber
        csd_continuousDischargeUSGS_pub$startDate <- base::as.POSIXct(
          usgsData$time, 
          tz = "UTC", 
          format = isDateFormat)
        csd_continuousDischargeUSGS_pub$endDate <- base::as.POSIXct(
          usgsData$time,
          tz = "UTC",
          format = isDateFormat)
        csd_continuousDischargeUSGS_pub$usgsDischarge <- usgsData$value*convCFStoLPS
        csd_continuousDischargeUSGS_pub$usgsDownloadDate <- base::as.POSIXct(
          downloadDate,
          tz = "UTC",
          format = isDateFormat)
        csd_continuousDischargeUSGS_pub$usgsValueQualCode <- usgsData$qualifier

        #Add regression ID to the publication table
        csd_continuousDischargeUSGS_pub$usgsDischargeRegID <- regID

        # Use the last regression for duplicate IDs, as in the original loop.
        regOrder <- base::rev(base::seq_len(base::nrow(dischargeRegressionUSGS)))
        regMatches <- base::match(
          csd_continuousDischargeUSGS_pub$usgsDischargeRegID,
          dischargeRegressionUSGS$usgsDischargeRegID[regOrder]
        )
        matchedRows <- base::which(!base::is.na(regMatches))
        matchedRegressions <- dischargeRegressionUSGS[
          regOrder[regMatches[matchedRows]], , drop = FALSE
        ]
        logUSGSDischarge <- base::log10(csd_continuousDischargeUSGS_pub$usgsDischarge[matchedRows])
        regSlope <- matchedRegressions$usgsDischargeRegSlope
        regIntercept <- matchedRegressions$usgsDischargeRegIntercept
        regSlopeSE <- matchedRegressions$usgsDischargeRegSlopeSE
        regInterceptSE <- matchedRegressions$usgsDischargeRegInterceptSE

        csd_continuousDischargeUSGS_pub$regressionDerivedDischarge[matchedRows] <-
          10^(logUSGSDischarge * regSlope + regIntercept)
        csd_continuousDischargeUSGS_pub$withRegressionUncQLower2Std[matchedRows] <-
          10^(logUSGSDischarge * (regSlope - 1.96 * regSlopeSE) + (regIntercept - 1.96 * regInterceptSE))
        csd_continuousDischargeUSGS_pub$withRegressionUncQUpper2Std[matchedRows] <-
          10^(logUSGSDischarge * (regSlope + 1.96 * regSlopeSE) + (regIntercept + 1.96 * regInterceptSE))
        csd_continuousDischargeUSGS_pub$withRegressionUncQLower1Std[matchedRows] <-
          10^(logUSGSDischarge * (regSlope - regSlopeSE) + (regIntercept - regInterceptSE))
        csd_continuousDischargeUSGS_pub$withRegressionUncQUpper1Std[matchedRows] <-
          10^(logUSGSDischarge * (regSlope + regSlopeSE) + (regIntercept + regInterceptSE))

        #Assign final QF based only on null timestamps
        csd_continuousDischargeUSGS_pub$dischargeFinalQF <- base::ifelse(base::is.na(csd_continuousDischargeUSGS_pub$usgsDischarge),1,0)

        outFileName <- base::gsub("surfacewater-physical","l4discharge",uncorrectedFile)
        outFileName <- base::gsub("EOS_1_min_001","CSD_USGS_100",outFileName)
        write_CSD_USGS <- base::try(NEONprocIS.base::def.wrte.parq(
          data = csd_continuousDischargeUSGS_pub,
          NameFile = base::paste(DirOutData,
                          outFileName,
                          sep = "/"),
          Schm = SchmUSGSOut
          ),
          silent=TRUE
          )
        if(base::inherits(write_CSD_USGS,"try-error")){
          log$error(base::paste0("Failed to write CSD_USGS file: ", DirOutData,"/",outFileName))
          base::stop(base::attr(write_CSD_USGS, "condition"))
        }else{
          log$info(base::paste0("Successfully wrote CSD_USGS file: ", DirOutData,"/",outFileName))
        }

        base::return()
      }
    }      
  }else{
    # Workflow for predicting corrected discharge ####
    if((length(EOS_1_min)>0 & length(CSD_15_min)>0)
       |(length(EOS_1_min)==0 & length(CSD_15_min)>0)){
      log$info(base::paste0("CSD file is available and will passed through. FileName: ",correctedFile))
      outFileName <-correctedFile
      if ("waterColumnHeightNullFailQM" %in% base::names(CSD_15_min)) {
        CSD_15_min$waterColumnHeightNullFailQM <- 100-as.numeric(CSD_15_min$waterColumnHeightNullFailQM)
      }
      CSD_15_min$dischargeCorrectionApplied[
        CSD_15_min$waterColumnHeightCorrectionApplied==1
        |CSD_15_min$dischargeCorrectedShiftPost==1
        |CSD_15_min$dischargeCorrectedShiftPre==1
        |CSD_15_min$dischargeGapFilledUSGS==1
        |CSD_15_min$dischargeGapFilledConstant==1
        |CSD_15_min$dischargeGapFilledInterpolation==1
      ] <- 1
      CSD_15_min$dischargeCorrectionApplied[
        CSD_15_min$dischargeCorrectionApplied!=1
      ] <- 0 
      missingHeaders <- base::setdiff(colHeaders, base::names(CSD_15_min))
      CSD_15_min[missingHeaders] <- NA
      CSD_15_min <- CSD_15_min[, colHeaders, drop = FALSE]
    }else{
      log$error(base::paste0("No SWE or CSD data available for this date."))
      base::stop()
    }
  }
  
  write_CSD_15_min <- try(NEONprocIS.base::def.wrte.parq(
    data = CSD_15_min,
    NameFile = paste(DirOutData,
                     outFileName,
                     sep = "/"),
    Schm = SchmCSDOut
    ),
    silent=TRUE
    )
  if(inherits(write_CSD_15_min,"try-error")){
    log$error(base::paste0("Failed to write CSD_15_min file: ", DirOutData,"/",outFileName))
  }else{
    log$info(base::paste0("Successfully wrote CSD_15_min file: ", DirOutData,"/",outFileName))
  }

  return()
}
