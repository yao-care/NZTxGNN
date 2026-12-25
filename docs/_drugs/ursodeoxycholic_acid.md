---
layout: default
title: Ursodeoxycholic Acid
parent: Model Prediction Only (L5)
nav_order: 472
evidence_level: L5
indication_count: 1
last_modified_at: 2026-11-24
description: "Ursodeoxycholic Acid: predicted new indication Homozygous familial hypercholesterolemia (evidence level L5). Approved use: Cholelithiasis, cholecystolithiasis, choledocholithiasis…"
monitor_inn: "URSODEOXYCHOLIC ACID"
predicted_indications: ["homozygous familial hypercholesterolemia"]
---

# Ursodeoxycholic Acid
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Ursodeoxycholic Acid: From Cholelithiasis to Homozygous Familial Hypercholesterolemia
{: .text-alpha }

## One-Sentence Summary

Ursodeoxycholic acid (UDCA) is a bile acid originally used to treat gallstone disease (cholelithiasis, cholecystolithiasis, choledocholithiasis) and primary biliary cholangitis.
The TxGNN model predicts it may be effective for **homozygous familial hypercholesterolemia (HoFH)**,
but there are currently **0 clinical trials** and **0 publications** supporting this direction, so the prediction rests on the model alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Cholelithiasis, cholecystolithiasis, choledocholithiasis, primary biliary cholangitis, Reynolds syndrome (no approved indication text is available from the New Zealand licence record) |
| Predicted New Indication | Homozygous familial hypercholesterolemia |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

Detailed mechanism of action data is not currently available. Based on known information, UDCA is a hydrophilic bile acid whose efficacy in gallstone disease and primary biliary cholangitis is established. Mechanistically, it may be applicable to disorders of cholesterol handling.

The proposed link runs through bile acid and cholesterol metabolism. UDCA is reported to reduce intestinal cholesterol absorption, suppress hepatic cholesterol synthesis and biliary cholesterol secretion, and modulate the bile acid pool (for example, through FXR-related signaling). This is why a model built on drug-disease network relationships would connect it with a lipid disorder.

However, this link is plausible but unverified, and there is a significant biological concern. HoFH is caused mainly by loss-of-function variants in *LDLR* (or *APOB*, *PCSK9*, *LDLRAP1*), leading to near-absent LDL receptor activity. Bile acid-mediated cholesterol lowering depends largely on upregulating LDL receptors, so a meaningful LDL-C-lowering effect in HoFH is doubtful. The high model score should therefore be read as a hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2397528 | Ursosan | Ursodeoxycholic acid | Cap 250 mg | Yes |
| 2729504 | APO-Ursodeoxycholic Acid | Ursodeoxycholic acid | Cap 250 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-ursodeoxycholic_acid-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Ursosan, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Ursosan is indicated in the treatment of chronic cholestatic liver diseases, including primary biliary cirrhosis (PBC) and primary sclerosing cholangitis (PSC).
> In primary biliary cirrhosis ursodeoxycholic acid improves liver enzymes and IgM and prevents worsening of liver histology in patients with less advanced forms of the disease, i.e. serum bilirubin less that 2 mg/dL and histologic changes in liver confined to the portal regions. Prevention of complications of chronic liver disease has not been established.

Source: [Ursosan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/u/Ursosancap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2397528; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-ursodeoxycholic_acid-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screening returned 100 potential interacting drugs in total; the first 20 listed are summarized here. Three are rated **Minor**: cyclosporine, aluminum hydroxide, and magaldrate. The remaining 17 have an unclassified severity (for example cyanocobalamin, calcitriol, folic acid, pravastatin, ramipril, lorazepam, tramadol, fluconazole, oseltamivir, erythromycin, sildenafil, pantoprazole, citalopram, moxifloxacin, nelfinavir, glimepiride, and indinavir). Notably, aluminum-containing antacids are commonly reported to bind bile acids and may reduce absorption, and cyclosporine absorption can be affected, so these warrant attention if the drug is used.

Package insert warnings and contraindications were not available for this report; please refer to the package insert for further safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction is supported only by a model score (0.9986), with no clinical trials or publications. The mechanism is also biologically questionable in HoFH, where LDL receptor function is largely absent.

<!-- review:begin nz-lic-20261106-ursodeoxycholic_acid-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The mechanism is also biologically questionable in HoFH, where LDL receptor function is largely absent. In addition, the only New Zealand authorization has been cancelled." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ursodeoxycholic_acid-1 -->

**To proceed, the following is needed:**
- Mechanism of action data for UDCA, and a critical assessment of whether any LDL-receptor-independent effect could matter in HoFH
- Preclinical or early clinical evidence of lipid lowering in HoFH or receptor-deficient models
- Package insert warnings and contraindications (currently blocking for safety screening)
- Review of the interaction profile, especially with bile acid-binding agents and cyclosporine

<!-- review:begin nz-lic-20261106-ursodeoxycholic_acid-2 -->

> **Review correction (2026-11-06)**: Originally stated: "Package insert warnings and contraindications (currently blocking for safety screening) / Clarification of the regulatory status and available formulations in New Zealand, since the sole licence is cancelled" Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-ursodeoxycholic_acid-2 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "In addition, the only New Zealand authorization has been cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-06 | Removed: "Clarification of the regulatory status and available formulations in New Zealand, since the sole licence is cancelled" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Ursosan added as a quotation | Added a sourced section | [Ursosan — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/u/Ursosancap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

