---
layout: default
title: Miconazole
parent: Moderate Evidence (L3-L4)
nav_order: 299
drugbank_id: DB01110
evidence_level: L4
indication_count: 1
last_modified_at: 2026-11-24
monitor_inn: "MICONAZOLE"
predicted_indications: ["acne (disease)"]
description: "Miconazole: predicted new indication Acne (disease) (evidence level L4). In New Zealand: 6 Pharmac Schedule items"
---

# Miconazole
{: .fs-9 }

Evidence Level: **L4** | Predicted Indications: **1** 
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

## Miconazole: Acne (disease)
{: .text-alpha }

## One-Sentence Summary

Miconazole is an imidazole antifungal originally used for fungal and yeast infections of the skin, nails and vagina (for example tinea pedis, cutaneous candidiasis and vulvovaginal candidiasis).
The TxGNN model predicts it may be useful for **acne**, but there are currently **no registered clinical trials** and only **4 publications**, which are mostly reviews, in vitro work or small studies. This is best treated as a research question rather than a validated indication.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Acne (disease) |
| TxGNN Prediction Score | 0.9954 |
| Evidence Level | L4 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for miconazole: "Miconazole is an antifungal drug. […] Miconazole inhibits the enzyme cytochrome P450 14α-demethylase which leads to inhibition of ergosterol synthesis, an essential component of the fungal cell membrane. Miconazole also affects the synthesis of triglycerides and fatty acids and inhibits oxidative and peroxidative enzymes, increasing the amount of reactive oxygen species within the cell." ([DailyMed: Oravig (miconazole) prescribing information, Galt Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dc2427ff-e566-4b48-b289-9e51c011250a), label version 2026-01-08; accessed 2026-11-20.) Based on known information, miconazole is an azole antifungal that inhibits fungal CYP51 (lanosterol 14-alpha-demethylase) and disrupts ergosterol synthesis. Its efficacy in superficial fungal skin infections is established, and it may be mechanistically applicable to acne through the pathways below.

The link between the original and new indications is indirect, and three lines of reasoning support it:
- **Anti-bacterial activity:** Azole antifungals show in vitro activity against *Cutibacterium (Propionibacterium) acnes*, the bacterium involved in acne vulgaris (PMID 20045949).
- **Overlap with yeast-driven disease:** *Malassezia* yeasts cause Pityrosporum folliculitis, an acne-like condition that is often misdiagnosed as acne vulgaris (PMID 8593718). An antifungal would logically help here, but this is a different disease.
- **Anti-inflammatory effects:** Miconazole has been reported to have anti-inflammatory effects on skin (PMID 18627330), which may be relevant to inflammatory acne lesions.

These pathways are plausible but not confirmed as the mechanism of benefit in acne vulgaris. The very high TxGNN score is a computational prediction and does not substitute for clinical evidence.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [18627330](https://pubmed.ncbi.nlm.nih.gov/18627330/) | 2008 | Review | Expert Opin Pharmacother | Overview of the multifaceted effects of miconazole on skin disorders; miconazole nitrate is a long-established imidazole antifungal |
| [15536660](https://pubmed.ncbi.nlm.nih.gov/15536660/) | 2004 | Clinical study (split-face, likely small) | Skin Res Technol | Split-face assessment in mild inflammatory catamenial acne in young women |
| [8593718](https://pubmed.ncbi.nlm.nih.gov/8593718/) | 1995 | Clinical study / therapeutic trial | Clin Exp Dermatol | 62 patients with Pityrosporum folliculitis, a condition often misdiagnosed as acne vulgaris; diagnosis and therapeutic trials (a different but acne-like condition) |
| [20045949](https://pubmed.ncbi.nlm.nih.gov/20045949/) | 2010 | In vitro study | Biol Pharm Bull | In vitro activity of azole antifungals against *P. acnes* isolated from patients with acne vulgaris |

---

## New Zealand Market Information

Indication text is not available for these authorizations.

<!-- review:begin nz-lic-20261106-miconazole-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Indication text is not available for these authorizations. All products listed are single-ingredient miconazole." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-miconazole-1 -->

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2405008 | Decozol | Miconazole | Oral gel 20 mg per g | Yes |
| 2184354 | Multichem | Miconazole nitrate | Crm 2% | Yes |
| 253278 | Daktarin | Miconazole nitrate | Lotn 2% | No |
| 253294 | Daktarin | Miconazole nitrate | Tinct 2% | No |
| 697648 | Micreme | Miconazole nitrate | Vaginal crm 2% with applicator | Yes |
| 704733 | Micreme H | Hydrocortisone with miconazole | Crm 1% with miconazole nitrate 2% | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-lsmpc-20261225-miconazole-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Decozol, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> DECOZOL oral gel is indicated for the treatment of clinically significant oral and gastrointestinal candidiasis.

Source: [Decozol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/decozolgel.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2405008; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-miconazole-1 -->

## Safety Considerations

- **Contraindications (from the knowledge graph, not label text):** liver disease and gallbladder disease are listed as drug-disease contraindication links.
- **Drug Interactions:** 100 interactions were found in the DDInter database. Most listed are Moderate; a few are Minor. Examples:
  - Moderate: paclitaxel, fentanyl, alfentanil, hydrocodone, acalabrutinib, nifedipine, amlodipine, amiodarone, amitriptyline, alprazolam, alfuzosin, aliskiren, alosetron, ethinylestradiol, estradiol
  - Minor: dolutegravir, loratadine, amphotericin B, ambrisentan

Please refer to the package insert for other safety information, including warnings and label contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The TxGNN score is high (0.9954), but the supporting evidence is limited to a review, in vitro data, a small split-face study and a study of a related but different condition. There are no registered clinical trials for acne (Evidence Level L4), and the safety review cannot be completed without the package insert. The idea is plausible and worth exploring as a research question, not yet as a development decision.

**To proceed, the following is needed:**
- Medsafe package insert warnings and contraindications, which are required for safety screening
- Detailed mechanism of action data (for example from DrugBank) to strengthen the mechanistic link
- Controlled clinical evidence in acne vulgaris specifically, such as a randomised trial of a topical formulation
- Confirmation of which topical formulations and indications are currently valid in New Zealand, and a route-compatibility check for acne treatment
- Review of the interaction profile, particularly if systemic exposure is expected

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "All products listed are single-ingredient miconazole" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-20 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Oravig (miconazole) prescribing information, Galt Pharmaceuticals, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dc2427ff-e566-4b48-b289-9e51c011250a) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Decozol added as a quotation | Added a sourced section | [Decozol — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/d/decozolgel.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

