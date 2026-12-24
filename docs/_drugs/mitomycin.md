---
layout: default
title: Mitomycin
parent: Model Prediction Only (L5)
nav_order: 306
evidence_level: L5
indication_count: 7
last_modified_at: 2026-11-20
monitor_inn: "mitomycin"
predicted_indications: ["solid pseudopapillary carcinoma of pancreas", "osteoclastic giant cell tumor of pancreas", "pancreatic carcinoma with mixed differentiation", "mixed ductal-endocrine carcinoma of pancreas", "undifferentiated pancreatic carcinoma", "pancreatic intraductal papillary-mucinous neoplasm", "pancreatic acinar cell cystadenocarcinoma"]
description: "Mitomycin: predicted new indication Solid pseudopapillary carcinoma of pancreas (evidence level L5). In New Zealand: 5 Pharmac Schedule items"
---

# Mitomycin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **7** 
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

## Mitomycin: Solid pseudopapillary carcinoma of pancreas
{: .text-alpha }

## One-Sentence Summary

Mitomycin is a cytotoxic chemotherapy drug, originally used for pancreatic adenocarcinoma.
The TxGNN model predicts it may be effective for **solid pseudopapillary carcinoma of the pancreas**,
but there are currently **no clinical trials** and **no publications** directly supporting this prediction, so it rests on model prediction alone.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Solid pseudopapillary carcinoma of pancreas |
| TxGNN Prediction Score | 0.9986 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (5 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 5 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Clinical Pharmacology section of the US FDA-approved prescribing information for mitomycin: "Mitomycin selectively inhibits the synthesis of deoxyribonucleic acid (DNA). The guanine and cytosine content correlates with the degree of mitomycin-induced cross-linking. At high concentrations of the drug, cellular RNA and protein synthesis are also suppressed." ([DailyMed: Mutamycin (mitomycin) prescribing information, Accord BioPharma Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=cbf0f6ba-3a53-4791-9a85-5c6b271eeb8e), label version 2025-03-12; accessed 2026-11-20.) Based on known information, mitomycin is a DNA cross-linking alkylating agent. Its efficacy in pancreatic adenocarcinoma is the basis of its original indication, and mechanistically its general cytotoxic activity may be applicable to other pancreatic tumours.

The predicted indication is a rare pancreatic tumour that is usually indolent and often cured by surgery, so cytotoxic therapy is rarely needed. The link to the original indication is therefore a general one (both are pancreatic neoplasms) and has not been confirmed by any study. The other top-ranked predictions are also pancreatic tumour subtypes, such as osteoclastic giant cell tumour, mixed-differentiation carcinoma, signet ring cell adenocarcinoma and undifferentiated carcinoma. Ten predictions were compiled in total. None has clinical trial support, and only four (ranks 4, 7, 8 and 9) have any literature, which is indirect.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

There is no literature for the top-ranked prediction. The table below lists the indirect publications linked to other predicted pancreatic indications. None of them demonstrates a mitomycin effect in those diseases.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [10897253](https://pubmed.ncbi.nlm.nih.gov/10897253/) | 2000 | Review | Strahlenther Onkol | Adjuvant and neoadjuvant radiochemotherapy in ductal pancreatic carcinoma; concerns ductal carcinoma, not the predicted tumour types |
| [8361472](https://pubmed.ncbi.nlm.nih.gov/8361472/) | 1993 | Clinical study | Nihon Geka Gakkai Zasshi | Tamoxifen added to immuno-chemotherapy (including mitomycin) after resection of pancreatic carcinoma; not mitomycin-specific |
| [15983445](https://pubmed.ncbi.nlm.nih.gov/15983445/) | 2005 | Case report | Pancreatology | Pseudomyxoma peritonei with a pancreatic intraductal papillary mucinous neoplasm, managed with intraperitoneal hyperthermic chemoperfusion; connection to mitomycin unclear |
| [2695183](https://pubmed.ncbi.nlm.nih.gov/2695183/) | 1989 | Review | Bull Cancer | General review of unknown primary tumours; not specific to pancreatic carcinoma or mitomycin |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2207605 | Baxter | Mitomycin C | Inj 1 mg for ECP | Yes |
| 2601761 | Teva | Mitomycin C | Inj 20 mg vial | Yes |
| 2137844 | Accord | Mitomycin C | Inj 5 mg vial | Yes |
| 2677016 | Mitomycin (Fresenius Kabi) | Mitomycin C | Inj 5 mg vial | Yes |
| 2686937 | Mitomycin (Sagent) | Mitomycin C | Inj 5 mg vial | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (DNA cross-linking alkylating agent) |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Monitoring Items | Complete blood count with platelets, renal function, and signs of haemolytic-uraemic syndrome |
| Handling Protection | Must follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-mitomycin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for mitomycin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Elimination | "Following instillation into the pyelocalyceal system, JELMYTO forms a semisolid gel which dissolves from normal kidney urine flow releasing mitomycin for up to 4 to 6 hours. Mitomycin is eliminated unchanged in the urine." |
| Metabolism | "Mitomycin is metabolized primarily in the liver, but metabolism occurs in other tissues as well. It is believed that the rate of clearance is inversely proportional to the maximal serum concentration because of saturation of the degradative pathways." |

Source: [DailyMed: Jelmyto (mitomycin) prescribing information, UroGen Pharma, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3d3d5053-5427-4a68-a40b-edb60699521e), label version 2025-07-09; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-mitomycin-1 -->

## Safety Considerations

- **Disease-level cautions (knowledge graph, not label text)**: Kidney disease, thrombocytopenia, blood coagulation disease, anaemia (including macrocytic anaemia), leukopenia, haemolytic-uraemic syndrome (including the typical form), congestive heart failure and heart failure, stomatitis, and pyoureter.
- **Drug Interactions**: 193 interactions were identified. Most are of unknown severity, and the main ones with a stated severity are:
  - Major: deferiprone, samarium (153Sm) lexidronam
  - Moderate: palifermin, strontium chloride Sr-89, fostamatinib
  - Minor: levofloxacin

  Warfarin, leucovorin, and several common supportive medicines (such as dexamethasone and ondansetron) are also listed, with unknown severity.

Package insert warnings and contraindications were not available for this report. Please refer to the package insert for full safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5), with no trials or direct literature. The target tumour is rare, usually indolent and mostly cured by surgery.

**To proceed, the following is needed:**
- Mechanism of action data
- Package insert warnings and contraindications for a formal safety screen
- Published case series or trial evidence of mitomycin in solid pseudopapillary neoplasms, or a clear clinical need for cytotoxic therapy in this setting
- Confirmation of whether any mitomycin product can be supplied in New Zealand, and by which route

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-20 | "Detailed mechanism of action data is not currently available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Mutamycin (mitomycin) prescribing information, Accord BioPharma Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=cbf0f6ba-3a53-4791-9a85-5c6b271eeb8e) |
| 2026-12-24 | Pharmacokinetics section added (Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Jelmyto (mitomycin) prescribing information, UroGen Pharma, Inc.](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=3d3d5053-5427-4a68-a40b-edb60699521e) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

